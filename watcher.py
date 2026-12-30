#!/usr/bin/env python3
"""Watch MeiGen's public gallery and post new items to a Telegram channel.

Source reality (checked against docs.meigen.ai, 2026-12-28):
  * There is NO documented public "latest/list gallery" REST endpoint.
  * GET https://www.meigen.ai/api/images/{id} is public (no auth) and
    returns one curated gallery item: id, text (the prompt), media_urls,
    thumbnail_url, model, author_*, created_at, ...
  * The remote MCP server at https://www.meigen.ai/api/mcp exposes
    search_gallery (no account authorization, anonymous searches are
    rate-limited, up to 6 entries per page) and get_inspiration.

So this watcher discovers items through MCP search_gallery for a
configurable query (MEIGEN_QUERY), enriches each id through the public
REST endpoint, de-duplicates against seen.json, and posts oldest-first
to Telegram. If you obtain a real list endpoint, set MEIGEN_LIST_URL to
a JSON URL returning a list (or an object containing one) of items with
id / media_urls / text fields and discovery will use that instead.

No CAPTCHA bypassing, no cookie scraping: on 403/429 from the source we
log clearly and exit 0 so the next scheduled run acts as the backoff.
"""

from __future__ import annotations

import hashlib
import html
import io
import json
import os
import re
import sys
import time
import urllib.parse
from datetime import datetime, timezone
from pathlib import Path

import requests

MEIGEN_BASE = os.environ.get("MEIGEN_BASE", "https://www.meigen.ai").rstrip("/")
MCP_URL = os.environ.get("MEIGEN_MCP_URL", f"{MEIGEN_BASE}/api/mcp")
SEEN_PATH = Path(os.environ.get("SEEN_PATH", "seen.json"))
SEEN_LIMIT = int(os.environ.get("SEEN_LIMIT", "2000"))
MAX_ITEMS_PER_RUN = int(os.environ.get("MAX_ITEMS_PER_RUN", "1"))
MEIGEN_QUERY = os.environ.get("MEIGEN_QUERY", "ai art")
# "featured" walks MeiGen's Popular/featured gallery in order;
# "search" watches search_gallery for MEIGEN_QUERY instead.
MEIGEN_MODE = os.environ.get("MEIGEN_MODE", "featured").strip().lower()
MEIGEN_PAGES = max(1, int(os.environ.get("MEIGEN_PAGES", "1")))
DRY_RUN = os.environ.get("DRY_RUN", "").lower() in {"1", "true", "yes"}
SEND_ON_FIRST_RUN = os.environ.get("SEND_ON_FIRST_RUN", "").lower() in {
    "1",
    "true",
    "yes",
}
USER_AGENT = "meigen-tg-watcher/1.0 (+https://www.meigen.ai)"
# Shown in the footer of every post, e.g. "More prompts: @promptbaank".
TG_CHANNEL_HANDLE = os.environ.get("TG_CHANNEL_HANDLE", "@promptbaank").strip()


def log(msg: str) -> None:
    print(f"[{datetime.now(timezone.utc).isoformat()}] {msg}", flush=True)


class SourceUnavailable(Exception):
    """403/429 (or similar) from MeiGen: log and back off, do not retry hard."""


# ---------------------------------------------------------------- HTTP --

def http_json(
    method: str,
    url: str,
    *,
    body: dict | None = None,
    headers: dict | None = None,
    timeout: int = 30,
) -> tuple[int, dict, dict]:
    """Return (status, parsed_json_or_{}, response_headers). Never raises
    for HTTP error statuses; raises SourceUnavailable only via callers."""
    # NOTE: requests is required here, not urllib: MeiGen's MCP endpoint
    # streams chunked SSE with inline image previews, and http.client
    # truncates that body at ~24 KB (verified 2026-12-28), while
    # requests/urllib3 reads it completely.
    all_headers = {
        "User-Agent": USER_AGENT,
        "Accept": "application/json, text/event-stream",
        **(headers or {}),
    }
    try:
        resp = requests.request(
            method, url, json=body, headers=all_headers, timeout=timeout
        )
    except requests.RequestException as e:
        raise SourceUnavailable(f"network error reaching source: {e}") from e
    return resp.status_code, parse_maybe_sse(resp.text), dict(resp.headers)


def parse_maybe_sse(raw: str) -> dict:
    """Parse a JSON body or a Streamable-HTTP SSE body (data: lines).

    MeiGen sometimes embeds literal newlines inside JSON strings in the
    SSE payload, which splits one event across lines without "data:"
    prefixes; reassemble those continuations and parse leniently.
    """
    raw = raw.strip()
    if not raw:
        return {}
    try:
        parsed = json.loads(raw, strict=False)
        return parsed if isinstance(parsed, dict) else {"_list": parsed}
    except json.JSONDecodeError:
        pass
    last: dict = {}
    for block in raw.split("\n\n"):
        lines = block.splitlines()
        payload_lines = []
        for line in lines:
            stripped = line.strip()
            if stripped.startswith("data:"):
                payload_lines.append(stripped[5:].strip())
            elif stripped.startswith("event:") or stripped.startswith("id:"):
                continue
            elif payload_lines:
                payload_lines.append(line)  # continuation of split payload
        if not payload_lines:
            continue
        try:
            obj = json.loads("\n".join(payload_lines), strict=False)
        except json.JSONDecodeError:
            continue
        # Prefer the JSON-RPC response event; trailing notification
        # events must not overwrite it.
        if isinstance(obj, dict) and ("result" in obj or "error" in obj):
            last = obj
        elif isinstance(obj, dict) and not last:
            last = obj
    return last

def check_source_status(status: int, headers: dict, what: str) -> None:
    if status in (403, 429):
        retry = headers.get("Retry-After") or headers.get("retry-after")
        raise SourceUnavailable(
            f"{what}: HTTP {status} from MeiGen"
            + (f", Retry-After={retry}s" if retry else "")
            + ". Backing off until the next scheduled run; "
            "not attempting any CAPTCHA/anti-bot bypass."
        )
    if status >= 400:
        raise RuntimeError(f"{what}: HTTP {status} from MeiGen")


# ------------------------------------------------------------- discovery --

def extract_items(node, out: list[dict], seen_ids: set[str]) -> None:
    """Recursively collect dicts that look like gallery items."""
    if isinstance(node, dict):
        item = normalize_item(node)
        if item and item["id"] not in seen_ids:
            seen_ids.add(item["id"])
            out.append(item)
        for value in node.values():
            extract_items(value, out, seen_ids)
    elif isinstance(node, list):
        for value in node:
            extract_items(value, out, seen_ids)
    elif isinstance(node, str) and node.strip().startswith(("{", "[")):
        try:
            extract_items(json.loads(node, strict=False), out, seen_ids)
        except json.JSONDecodeError:
            pass


def normalize_item(raw: dict) -> dict | None:
    media = (
        raw.get("media_urls")
        or raw.get("mediaUrls")
        or raw.get("image_urls")
        or raw.get("imageUrls")
        or []
    )
    if isinstance(media, str):
        media = [media]
    for key in ("thumbnail_url", "thumbnailUrl", "previewUrl", "preview_url", "image_url", "imageUrl", "url"):
        val = raw.get(key)
        if isinstance(val, str) and val.startswith("http") and val not in media:
            # Only treat a bare `url` as media if it looks like an image.
            if key != "url" or any(
                val.lower().split("?")[0].endswith(ext)
                for ext in (".jpg", ".jpeg", ".png", ".webp", ".gif")
            ):
                media = [*media, val]
    media = [m for m in media if isinstance(m, str) and m.startswith("http")]
    prompt = raw.get("text") or raw.get("prompt") or raw.get("promptExcerpt") or ""
    if not isinstance(prompt, str):
        prompt = json.dumps(prompt, ensure_ascii=False)
    item_id = raw.get("id") or raw.get("imageId") or raw.get("image_id")
    if not media and not prompt:
        return None
    if not item_id:
        if not media:
            return None
        item_id = "sha256:" + hashlib.sha256(
            (media[0] + "\n" + prompt).encode()
        ).hexdigest()[:32]
    return {
        "id": str(item_id),
        "media_urls": media[:10],
        "prompt": prompt.strip(),
        "model": raw.get("model") or "",
        "author": raw.get("author_username")
        or raw.get("author_display_name")
        or raw.get("author")
        or "",
        "created_at": raw.get("created_at") or raw.get("createdAt") or "",
    }


def discover_via_list_url(url: str) -> list[dict]:
    headers = {}
    api_key = os.environ.get("MEIGEN_API_KEY", "").strip()
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"
    status, payload, resp_headers = http_json("GET", url, headers=headers)
    check_source_status(status, resp_headers, "MEIGEN_LIST_URL")
    items: list[dict] = []
    extract_items(payload, items, set())
    return items


def discover_via_mcp(query: str, pages: int) -> list[dict]:
    """MCP Streamable HTTP: initialize -> tools/call search_gallery."""
    session_headers: dict[str, str] = {}
    status, payload, resp_headers = http_json(
        "POST",
        MCP_URL,
        body={
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-03-26",
                "capabilities": {},
                "clientInfo": {"name": "meigen-tg-watcher", "version": "1.0"},
            },
        },
    )
    check_source_status(status, resp_headers, "MCP initialize")
    session_id = resp_headers.get("Mcp-Session-Id") or resp_headers.get(
        "mcp-session-id"
    )
    if session_id:
        session_headers["Mcp-Session-Id"] = session_id
        http_json(
            "POST",
            MCP_URL,
            body={"jsonrpc": "2.0", "method": "notifications/initialized"},
            headers=session_headers,
        )

    items: list[dict] = []
    found: set[str] = set()
    arguments: dict = {"query": query, "limit": 6}
    for page in range(pages):
        status, payload, resp_headers = http_json(
            "POST",
            MCP_URL,
            body={
                "jsonrpc": "2.0",
                "id": 10 + page,
                "method": "tools/call",
                "params": {"name": "search_gallery", "arguments": arguments},
            },
            headers=session_headers,
        )
        check_source_status(status, resp_headers, "MCP search_gallery")
        if isinstance(payload.get("error"), dict):
            raise RuntimeError(
                f"MCP search_gallery error: {payload['error'].get('message', payload['error'])}"
            )
        result = payload.get("result", payload)
        extract_items(result, items, found)
        # Pagination contract from MeiGen docs: keep query/limit/snapshotId,
        # pass nextOffset as offset, stop when hasMore is false. The fields
        # may live in structuredContent or inside the JSON text content.
        page_info = find_pagination(result)
        if not page_info.get("hasMore"):
            break
        arguments = {
            "query": query,
            "limit": 6,
            "offset": page_info.get("nextOffset"),
            "snapshotId": page_info.get("snapshotId"),
        }
    return items


def _mcp_session() -> dict:
    """Initialize an MCP session; return headers for subsequent calls."""
    status, _payload, resp_headers = http_json(
        "POST",
        MCP_URL,
        body={
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-03-26",
                "capabilities": {},
                "clientInfo": {"name": "meigen-tg-watcher", "version": "1.0"},
            },
        },
    )
    check_source_status(status, resp_headers, "MCP initialize")
    headers: dict = {}
    session_id = resp_headers.get("Mcp-Session-Id") or resp_headers.get(
        "mcp-session-id"
    )
    if session_id:
        headers["Mcp-Session-Id"] = session_id
        http_json(
            "POST",
            MCP_URL,
            body={"jsonrpc": "2.0", "method": "notifications/initialized"},
            headers=headers,
        )
    return headers


def _mcp_tool(headers: dict, call_id: int, name: str, arguments: dict) -> dict:
    status, payload, resp_headers = http_json(
        "POST",
        MCP_URL,
        body={
            "jsonrpc": "2.0",
            "id": call_id,
            "method": "tools/call",
            "params": {"name": name, "arguments": arguments},
        },
        headers=headers,
    )
    check_source_status(status, resp_headers, f"MCP {name}")
    if isinstance(payload.get("error"), dict):
        raise RuntimeError(
            f"MCP {name} error: {payload['error'].get('message', payload['error'])}"
        )
    return payload.get("result", payload)


def discover_featured(
    seen_set: set[str], start_offset: int, max_items: int, max_pages: int = 10
) -> tuple[list[dict], int, int]:
    """Walk the Popular/featured gallery from `start_offset`.

    Returns (fresh items in featured order, offset to resume from next
    run, total items scanned). Pages with no fresh items are skipped;
    the resume offset stays on a page that still has unposted fresh
    items, so each run makes only a couple of source requests.
    """
    headers = _mcp_session()
    offset = max(0, start_offset)
    scanned = 0
    for page in range(max_pages):
        result = _mcp_tool(
            headers, 20 + page, "browse_gallery", {"offset": offset, "limit": 6}
        )
        items: list[dict] = []
        extract_items(result, items, set())
        scanned += len(items)
        page_info = find_pagination(result)
        fresh = [i for i in items if i["id"] not in seen_set]
        log(
            f"Featured offset={offset}: {len(items)} item(s), "
            f"{len(fresh)} fresh"
        )
        if fresh:
            # Resume on this same page next run; seen.json filters out
            # the ones already posted.
            return fresh[:max_items], offset, scanned
        if not page_info.get("hasMore"):
            return [], 0, scanned  # reached the end; restart from top
        next_offset = page_info.get("nextOffset")
        offset = int(next_offset) if isinstance(next_offset, int) else offset + 6
    return [], offset, scanned


def find_pagination(node) -> dict:
    if isinstance(node, dict):
        if "hasMore" in node or "nextOffset" in node:
            return node
        for value in node.values():
            found = find_pagination(value)
            if found:
                return found
    elif isinstance(node, list):
        for value in node:
            found = find_pagination(value)
            if found:
                return found
    elif isinstance(node, str) and node.strip().startswith(("{", "[")):
        try:
            return find_pagination(json.loads(node))
        except json.JSONDecodeError:
            return {}
    return {}


def enrich(item: dict) -> dict:
    """Fill prompt/media from the public GET /api/images/{id} endpoint."""
    if item["id"].startswith(("sha256:", "prompthero:")):
        return item
    url = f"{MEIGEN_BASE}/api/images/{urllib.parse.quote(item['id'], safe='')}"
    status, payload, resp_headers = http_json("GET", url)
    if status in (401, 403) and os.environ.get("MEIGEN_API_KEY"):
        status, payload, resp_headers = http_json(
            "GET",
            url,
            headers={"Authorization": f"Bearer {os.environ['MEIGEN_API_KEY']}"},
        )
    if status == 429:
        check_source_status(status, resp_headers, "GET /api/images/{id}")
    if status >= 400:
        log(f"enrich {item['id']}: HTTP {status}, keeping search result as-is")
        return item
    found: list[dict] = []
    extract_items(payload, found, set())
    for candidate in found:
        if candidate["id"] == item["id"] or candidate["media_urls"]:
            merged = {**item}
            for key in ("media_urls", "prompt", "model", "author", "created_at"):
                if candidate.get(key):
                    merged[key] = candidate[key]
            return merged
    return item


# ------------------------------------------------------------------ seen --

def load_seen() -> list[str]:
    if not SEEN_PATH.exists():
        return []
    try:
        data = json.loads(SEEN_PATH.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError) as e:
        log(f"WARNING: cannot read {SEEN_PATH} ({e}); treating as empty")
        return []
    if isinstance(data, list):
        return [str(x) for x in data]
    if isinstance(data, dict) and isinstance(data.get("seen"), list):
        return [str(x) for x in data["seen"]]
    return []


def _load_state_value(key: str) -> int:
    if not SEEN_PATH.exists():
        return 0
    try:
        data = json.loads(SEEN_PATH.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError):
        return 0
    if isinstance(data, dict) and isinstance(data.get(key), int):
        return max(0, data[key])
    return 0


def load_browse_offset() -> int:
    return _load_state_value("browse_offset")


def load_posted_hashes() -> list[str]:
    if not SEEN_PATH.exists():
        return []
    try:
        data = json.loads(SEEN_PATH.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError):
        return []
    if isinstance(data, dict) and isinstance(data.get("posted_hashes"), list):
        return [str(x) for x in data["posted_hashes"]]
    return []


def content_hashes(item: dict) -> list[str]:
    """Hashes of each prompt segment, for duplicate detection even when
    the same prompt reappears under a different MeiGen id."""
    hashes = []
    for segment in split_prompts(item.get("prompt") or ""):
        normalized = re.sub(r"\s+", " ", segment.strip().lower())
        if normalized:
            hashes.append(hashlib.sha256(normalized.encode()).hexdigest())
    return hashes


def save_seen(
    seen: list[str],
    browse_offset: int | None = None,
    tg_update_offset: int | None = None,
    posted_hashes: list[str] | None = None,
) -> None:
    trimmed = seen[-SEEN_LIMIT:]
    if browse_offset is None:
        browse_offset = load_browse_offset()
    if tg_update_offset is None:
        tg_update_offset = _load_state_value("tg_update_offset")
    if posted_hashes is None:
        posted_hashes = load_posted_hashes()
    payload = {
        "version": 1,
        "updated_at": datetime.now(timezone.utc).isoformat(),
        "browse_offset": browse_offset,
        "tg_update_offset": tg_update_offset,
        "posted_hashes": posted_hashes[-SEEN_LIMIT:],
        "seen": trimmed,
    }
    tmp = SEEN_PATH.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=1), encoding="utf-8")
    tmp.replace(SEEN_PATH)


# -------------------------------------------------------------- telegram --

def prepare_photo_bytes(data: bytes) -> bytes:
    """Return JPEG bytes small enough for a Telegram photo upload.

    Converts PNG/WebP to JPEG, caps the longest side at 2560 px and
    lowers quality until the result is under ~4.5 MB.
    """
    from PIL import Image

    img = Image.open(io.BytesIO(data))
    img = img.convert("RGB")
    img.thumbnail((2560, 2560))
    for quality in (88, 80, 72, 64):
        buf = io.BytesIO()
        img.save(buf, "JPEG", quality=quality, optimize=True)
        out = buf.getvalue()
        if len(out) <= 4_500_000:
            return out
    return out


class Telegram:
    def __init__(self, token: str, channel_id: str) -> None:
        self._base = f"https://api.telegram.org/bot{token}"
        self.channel_id = channel_id

    def call(self, method: str, body: dict) -> dict:
        for attempt in range(4):
            try:
                status, payload, _ = http_json(
                    "POST", f"{self._base}/{method}", body=body, timeout=60
                )
            except SourceUnavailable as e:
                # Transient network error talking to Telegram: retry with
                # backoff instead of failing the whole run.
                if attempt == 3:
                    raise
                wait = 2 ** (attempt + 1)
                log(f"Telegram {method} network error ({e}); retrying in {wait}s")
                time.sleep(wait)
                continue
            if payload.get("ok"):
                return payload
            retry_after = (
                payload.get("parameters", {}).get("retry_after")
                if isinstance(payload.get("parameters"), dict)
                else None
            )
            if status == 429 and retry_after is not None and attempt < 3:
                wait = min(int(retry_after) + 1, 120)
                log(f"Telegram 429 on {method}; waiting {wait}s (Retry-After)")
                time.sleep(wait)
                continue
            raise RuntimeError(
                f"Telegram {method} failed: HTTP {status} "
                f"{payload.get('description', payload)}"
            )
        raise RuntimeError(f"Telegram {method}: retries exhausted")

    def get_updates(self, offset: int) -> list[dict]:
        payload = self.call(
            "getUpdates",
            {"offset": offset, "timeout": 0, "allowed_updates": ["message"]},
        )
        return payload.get("result", [])

    def send_text(self, chat_id, text: str) -> None:
        self.call("sendMessage", {"chat_id": chat_id, "text": text})

    def send_photo_upload(self, photo_url: str, caption: str) -> None:
        """Download the image, shrink it, and upload it as a real photo.

        Telegram refuses sendPhoto-by-URL for files over 5 MB, and MeiGen
        PNGs are often 9 MB+, which used to degrade the post to a bare
        text message with a link instead of the reference photo.
        """
        resp = requests.get(
            photo_url, timeout=60, headers={"User-Agent": USER_AGENT}
        )
        resp.raise_for_status()
        data = prepare_photo_bytes(resp.content)
        for attempt in range(4):
            try:
                up = requests.post(
                    f"{self._base}/sendPhoto",
                    data={
                        "chat_id": self.channel_id,
                        "caption": caption[:1024],
                        "parse_mode": "HTML",
                    },
                    files={"photo": ("photo.jpg", data, "image/jpeg")},
                    timeout=120,
                )
            except requests.RequestException as e:
                if attempt == 3:
                    raise RuntimeError(f"Telegram sendPhoto upload: {e}") from e
                wait = 2 ** (attempt + 1)
                log(f"Telegram sendPhoto upload error ({e}); retrying in {wait}s")
                time.sleep(wait)
                continue
            payload = up.json() if up.content else {}
            if payload.get("ok"):
                return
            raise RuntimeError(
                f"Telegram sendPhoto upload failed: HTTP {up.status_code} "
                f"{payload.get('description', payload)}"
            )

    def send_item(self, item: dict) -> None:
        """Post photo/prompt pairs separately: one photo, one prompt.

        If the item text contains several prompts ("Prompt 1 ...",
        "Prompt 2 ...") and the item has several photos, each photo is
        posted with its own prompt as its own post. Extra prompts without
        a photo (or extra photos without a prompt) are not posted.
        """
        segments = split_prompts(item.get("prompt") or "")
        media = item["media_urls"]
        if media:
            pairs = list(zip(media, segments))
        else:
            pairs = [(None, segments[0])]
        for photo, segment in pairs:
            caption = build_caption(item, segment)
            if photo is None:
                self.call(
                    "sendMessage",
                    {
                        "chat_id": self.channel_id,
                        "text": caption[:4096],
                        "parse_mode": "HTML",
                    },
                )
            else:
                try:
                    self.call(
                        "sendPhoto",
                        {
                            "chat_id": self.channel_id,
                            "photo": photo,
                            "caption": caption[:1024],
                            "parse_mode": "HTML",
                        },
                    )
                except RuntimeError as e:
                    # Most common cause: the image is over Telegram's 5 MB
                    # limit for photos sent by URL. Download, compress and
                    # upload it as a real photo before giving up to text.
                    log(f"sendPhoto by URL failed ({e}); uploading compressed copy")
                    try:
                        self.send_photo_upload(photo, caption)
                    except Exception as e2:
                        log(f"photo upload failed ({e2}); falling back to text")
                        self.call(
                            "sendMessage",
                            {
                                "chat_id": self.channel_id,
                                "text": (caption + "\n" + html.escape(photo))[:4096],
                                "parse_mode": "HTML",
                            },
                        )
            # The prompt itself, in a tap-to-copy code block, right below.
            # The last chunk ends with the channel handle below the code
            # box, so a forwarded prompt leads back to the channel.
            chunks = chunk_text(segment, 3500)
            for i, chunk in enumerate(chunks):
                text = f"<pre>{html.escape(chunk)}</pre>"
                if i == len(chunks) - 1 and TG_CHANNEL_HANDLE:
                    text += (
                        "\n\n✨ More prompts: "
                        f"{html.escape(TG_CHANNEL_HANDLE)}"
                    )
                self.call(
                    "sendMessage",
                    {
                        "chat_id": self.channel_id,
                        "text": text,
                        "parse_mode": "HTML",
                    },
                )
                time.sleep(1)

# Style/subject keywords -> hashtag, matched against the prompt text so
# every post gets hashtags relevant to what the prompt creates.
STYLE_TAGS: list[tuple[tuple[str, ...], str]] = [
    (("portrait",), "#Portrait"),
    (("anime",), "#AnimeArt"),
    (("manga",), "#MangaArt"),
    (("cyberpunk",), "#Cyberpunk"),
    (("steampunk",), "#Steampunk"),
    (("fantasy", "magical", "wizard", "witch", "elf"), "#FantasyArt"),
    (("sci-fi", "science fiction", "futuristic", "spaceship"), "#SciFiArt"),
    (("robot", "android", "cyborg"), "#RobotArt"),
    (("landscape", "scenery", "vista"), "#Landscape"),
    (("nature", "wildlife"), "#NatureArt"),
    (("ocean", "sea ", "beach", "underwater", "wave"), "#Ocean"),
    (("forest", "jungle", "tree"), "#Forest"),
    (("mountain",), "#Mountains"),
    (("city", "urban", "street", "tokyo", "neon city"), "#Cityscape"),
    (("architecture", "building", "castle", "temple"), "#Architecture"),
    (("fashion", "outfit", "dress", "model wearing"), "#FashionPhotography"),
    (("food", "cuisine", "dish", "coffee", "cake"), "#FoodPhotography"),
    (("cat", "kitten"), "#CatArt"),
    (("dog", "puppy"), "#DogArt"),
    (("car", "vehicle", "motorcycle"), "#CarPhotography"),
    (("space", "astronaut", "galaxy", "planet", "nebula"), "#SpaceArt"),
    (("watercolor",), "#Watercolor"),
    (("oil painting",), "#OilPainting"),
    (("pixel art",), "#PixelArt"),
    (("3d render", "octane render", "blender", "cgi"), "#Render3D"),
    (("cartoon",), "#CartoonArt"),
    (("comic",), "#ComicArt"),
    (("photorealistic", "hyperrealistic", "realistic", "photo of"), "#Photorealistic"),
    (("neon",), "#NeonArt"),
    (("vintage", "retro"), "#RetroStyle"),
    (("minimalist", "minimal"), "#Minimalist"),
    (("abstract",), "#AbstractArt"),
    (("surreal", "dreamlike"), "#SurrealArt"),
    (("gothic", "dark ", "horror", "spooky"), "#DarkArt"),
    (("cute", "kawaii", "chibi"), "#Kawaii"),
    (("warrior", "knight", "samurai"), "#WarriorArt"),
    (("dragon",), "#DragonArt"),
    (("flower", "floral", "rose", "blossom"), "#FloralArt"),
    (("sunset", "sunrise", "golden hour"), "#GoldenHour"),
    (("night", "moonlight", "starry"), "#NightPhotography"),
    (("winter", "snow"), "#WinterArt"),
    (("desert",), "#Desert"),
    (("interior", "living room", "bedroom design"), "#InteriorDesign"),
    (("logo",), "#LogoDesign"),
    (("poster",), "#PosterDesign"),
    (("character design", "character sheet"), "#CharacterDesign"),
    (("digital art", "digital painting", "illustration"), "#DigitalArt"),
    (("cinematic", "film still", "movie scene"), "#Cinematic"),
    (("macro",), "#MacroPhotography"),
    (("aerial", "drone shot", "bird's eye"), "#AerialPhotography"),
    (("woman", "girl", "female"), "#PortraitArt"),
    (("man ", "boy", "male"), "#CharacterArt"),
]

_STOPWORDS = {
    "with", "from", "that", "this", "there", "their", "wearing", "style",
    "image", "photo", "picture", "detailed", "highly", "ultra", "quality",
    "resolution", "render", "rendered", "lighting", "background", "scene",
    "view", "shot", "close", "full", "body", "and", "the", "for", "very",
    "more", "than", "into", "over", "under", "about", "against", "while",
    "beautiful", "stunning", "amazing", "masterpiece", "best", "award",
    "winning", "trending", "artstation", "sharp", "focus", "depth",
    "field", "colors", "color", "colour", "vibrant", "soft", "dramatic",
}


MODEL_TAGS = [
    ("nanobanana", "#NanoBanana"),
    ("gptimage", "#GPTImage"),
    ("gpt image", "#GPTImage"),
    ("chatgpt", "#ChatGPT"),
    ("midjourney", "#Midjourney"),
    ("flux", "#FluxAI"),
    ("grok", "#GrokImagine"),
    ("dall", "#DALLE"),
    ("stable diffusion", "#StableDiffusion"),
    ("ideogram", "#Ideogram"),
    ("leonardo", "#LeonardoAI"),
    ("firefly", "#AdobeFirefly"),
    ("imagen", "#Imagen"),
    ("seedream", "#Seedream"),
    ("qwen", "#QwenImage"),
]


def model_tag(model: str) -> str | None:
    text = (model or "").lower()
    for key, tag in MODEL_TAGS:
        if key in text:
            return tag
    return None


def make_hashtags(prompt: str, count: int = 4, model: str = "") -> list[str]:
    """Exactly `count` hashtags: style/subject tags plus the model tag
    and #AIPrompts, so posts surface in Telegram hashtag/keyword search."""
    text = f" {prompt.lower()} "
    matched: list[tuple[int, str]] = []
    for keywords, tag in STYLE_TAGS:
        positions = [text.find(k) for k in keywords if k in text]
        if positions:
            matched.append((min(positions), tag))
    tags: list[str] = []
    for _, tag in sorted(matched):
        if tag not in tags:
            tags.append(tag)
    if len(tags) < count:
        # Fill from the prompt's own most frequent meaningful words.
        words = re.findall(r"[a-z][a-z-]{3,19}", prompt.lower())
        freq: dict[str, int] = {}
        first: dict[str, int] = {}
        for i, w in enumerate(words):
            w = w.strip("-")
            if not 4 <= len(w) <= 20 or w in _STOPWORDS:
                continue
            freq[w] = freq.get(w, 0) + 1
            first.setdefault(w, i)
        for w in sorted(freq, key=lambda w: (-freq[w], first[w])):
            tag = "#" + "".join(part.capitalize() for part in w.split("-"))
            if tag not in tags:
                tags.append(tag)
            if len(tags) >= count:
                break
    for filler in ("#AIArt", "#PromptBank", "#PromptEngineering"):
        if len(tags) >= count:
            break
        if filler not in tags:
            tags.append(filler)
    # Reserve the last slots for discoverability tags.
    reserved = [t for t in (model_tag(model), "#AIPrompts") if t]
    tags = [t for t in tags if t not in reserved]
    return (tags[: count - len(reserved)] + reserved)[:count]


_PROMPT_HEADING = re.compile(
    r"(?im)^[ \t]*(?:prompt|پرامپت)\s*(?:\d+|one|two|three|four|five|six)\b"
)


def split_prompts(text: str) -> list[str]:
    """Split a multi-prompt text into individual prompts.

    Splits on "Prompt 1 / Prompt 2 / ..." headings, or on --- / ***
    separator lines. A single prompt returns a one-item list.
    """
    text = (text or "").strip()
    if not text:
        return ["(no prompt available)"]
    starts = [m.start() for m in _PROMPT_HEADING.finditer(text)]
    if len(starts) >= 2:
        parts = []
        # Keep any intro before "Prompt 1" with the first prompt only if
        # it is substantial; short intros are dropped.
        for i, start in enumerate(starts):
            end = starts[i + 1] if i + 1 < len(starts) else len(text)
            part = text[start:end].strip()
            if part:
                parts.append(part)
        if parts:
            return parts
    parts = [p.strip() for p in re.split(r"(?m)^\s*(?:---+|\*\*\*+)\s*$", text)]
    parts = [p for p in parts if p]
    return parts or [text]


def build_caption(item: dict, prompt_segment: str) -> str:
    """Photo caption in the channel's fixed structure:

        📝 Full prompt below 👇

        🤖 Model: <model>

        #tag1 #tag2 #tag3 #tag4

        More prompts: @promptbaank

    No source branding, no author, no item ID. Hashtags are derived
    from this post's own prompt segment.
    """
    lines = ["📝 Full prompt below 👇"]
    if item.get("model"):
        lines.append(f"🤖 Model: {html.escape(str(item['model']))}")
    lines.append(" ".join(make_hashtags(prompt_segment, model=str(item.get("model") or ""))))
    if TG_CHANNEL_HANDLE:
        lines.append(f"More prompts: {html.escape(TG_CHANNEL_HANDLE)}")
    return "\n\n".join(lines)

def chunk_text(text: str, size: int) -> list[str]:
    chunks = []
    while text:
        if len(text) <= size:
            chunks.append(text)
            break
        cut = text.rfind("\n", 0, size)
        if cut < size // 2:
            cut = size
        chunks.append(text[:cut])
        text = text[cut:].lstrip("\n")
    return chunks



_MEIGEN_ID = re.compile(
    r"community_[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}|\d{12,}"
)


_PROMPTHERO_URL = re.compile(
    r"https?://(?:www\.)?prompthero\.com/prompt/([A-Za-z0-9][^\s\"'<>]*)"
)


def extract_prompthero_urls(text: str) -> list[str]:
    """PromptHero prompt-page URLs found in a message (deduped)."""
    urls: list[str] = []
    for match in _PROMPTHERO_URL.finditer(text or ""):
        url = match.group(0).rstrip(").,")
        if url not in urls:
            urls.append(url)
    return urls


def parse_prompthero_page(page_html: str, url: str) -> dict:
    """Extract photo, prompt and model from a PromptHero prompt page."""
    slug = url.rstrip("/").rsplit("/", 1)[-1]
    item_id = "prompthero:" + slug.split("-", 1)[0]

    def meta(prop: str) -> str:
        m = re.search(
            rf'<meta[^>]+(?:property|name)="{re.escape(prop)}"[^>]+content="([^"]*)"',
            page_html,
        ) or re.search(
            rf'<meta[^>]+content="([^"]*)"[^>]+(?:property|name)="{re.escape(prop)}"',
            page_html,
        )
        return html.unescape(m.group(1)) if m else ""

    image = meta("og:image")
    # og:image is a multi-MB PNG; the 1080px WebP copy is tiny and
    # Telegram accepts it, so prefer that when the URL shape allows.
    cdn = re.match(r"https://cdn\.prompthero\.com/([a-z0-9]+)-", image)
    if cdn:
        image = f"https://img.prompthero.com/{cdn.group(1)}/1080.webp"
    description = meta("description")
    model_match = re.match(r"(.+?)\s+prompt\s*·", description)
    model = model_match.group(1).strip() if model_match else ""
    if not model:
        slug_model = re.search(
            r"-(midjourney|chatgpt-image|flux|stable-diffusion|ideogram|"
            r"leonardo|imagen|nano-banana|hunyuan|hero)-?(\d+(?:-\d+)?)?-",
            slug,
        )
        if slug_model:
            model = slug_model.group(1).replace("-", " ").title()
            if slug_model.group(2):
                model += " " + slug_model.group(2).replace("-", ".")

    prompt = ""
    block = re.search(
        r'<div class="bg-muted/50 rounded-lg px-4 py-3">(.*?)</div>\s*</div>',
        page_html,
        re.S,
    )
    if block:
        prompt = html.unescape(re.sub(r"<[^>]+>", "", block.group(1)))
        prompt = re.sub(r"\s+", " ", prompt).strip()
    if not prompt or not image:
        raise ValueError("prompt/media not found on this PromptHero page")
    return {
        "id": item_id,
        "media_urls": [image],
        "prompt": prompt,
        "model": model,
        "author": "",
        "created_at": "",
    }


def fetch_prompthero_item(url: str) -> dict:
    resp = requests.get(url, timeout=30, headers={"User-Agent": USER_AGENT})
    resp.raise_for_status()
    return parse_prompthero_page(resp.text, url)


def extract_meigen_ids(text: str) -> list[str]:
    """Extract MeiGen item ids from a message containing page links.

    Accepts any meigen.ai URL shape (the id is the long numeric or
    community_<uuid> token in it) or a bare id.
    """
    ids: list[str] = []
    for match in _MEIGEN_ID.finditer(text or ""):
        if match.group(0) not in ids:
            ids.append(match.group(0))
    return ids


def run_inbox(tg_token: str, tg_channel: str) -> int:
    """Post items whose links the owner sent to the bot in private chat.

    Only messages from TG_OWNER_ID are honored. Send a meigen.ai link
    and the item is published to the channel in the usual style; add
    the word "force" (or "دوباره") to repost an already-posted item.
    """
    owner = os.environ.get("TG_OWNER_ID", "").strip()
    if not owner:
        log("NOT CONFIGURED: TG_OWNER_ID is missing; inbox disabled, "
            "updates left unconsumed.")
        return 0
    telegram = Telegram(tg_token, tg_channel)
    seen = load_seen()
    offset = _load_state_value("tg_update_offset")
    updates = telegram.get_updates(offset)
    log(f"Inbox: {len(updates)} update(s) from offset={offset}")
    for update in updates:
        offset = max(offset, int(update.get("update_id", 0)) + 1)
        msg = update.get("message") or {}
        chat = msg.get("chat") or {}
        sender = str((msg.get("from") or {}).get("id", ""))
        text = msg.get("text") or msg.get("caption") or ""
        if chat.get("type") != "private" or sender != owner:
            continue
        jobs = [
            (i, lambda i=i: enrich(
                {"id": i, "media_urls": [], "prompt": "",
                 "model": "", "author": "", "created_at": ""}))
            for i in extract_meigen_ids(text)
        ] + [
            ("prompthero:" + u.rstrip("/").rsplit("/", 1)[-1].split("-", 1)[0],
             lambda u=u: fetch_prompthero_item(u))
            for u in extract_prompthero_urls(text)
        ]
        if not jobs:
            telegram.send_text(
                chat["id"],
                "لینک صفحه meigen.ai یا prompthero.com را بفرستید تا در کانال "
                "منتشر کنم. برای انتشار مجدد یک پست تکراری، کلمه force را "
                "هم بنویسید.",
            )
            continue
        force = "force" in text.lower() or "دوباره" in text
        posted_hashes = load_posted_hashes()
        for item_id, load_item in jobs:
            try:
                item = load_item()
                if not item.get("prompt") or not item.get("media_urls"):
                    raise ValueError("prompt/media not found for this link")
                hashes = content_hashes(item)
                if not force and (
                    item_id in seen
                    or any(h in posted_hashes for h in hashes)
                ):
                    if item_id not in seen:
                        seen.append(item_id)
                        save_seen(seen, tg_update_offset=offset)
                    telegram.send_text(
                        chat["id"],
                        "⚠️ این لینک قبلاً در کانال منتشر شده است، پس دوباره "
                        "پستش نکردم. یک لینک دیگر بفرستید. "
                        "(برای انتشار مجدد همین پست، کلمه force را هم بنویسید.)",
                    )
                    continue
                telegram.send_item(item)
                for h in hashes:
                    if h not in posted_hashes:
                        posted_hashes.append(h)
            except Exception as e:  # noqa: BLE001 - report back to owner
                log(f"Inbox post failed for {item_id}: {e}")
                telegram.send_text(chat["id"], f"❌ منتشر نشد: {e}")
                continue
            if item_id not in seen:
                seen.append(item_id)
            save_seen(seen, tg_update_offset=offset,
                      posted_hashes=posted_hashes)
            log(f"Inbox posted {item_id}")
            telegram.send_text(chat["id"], "✅ در کانال منتشر شد.")
    save_seen(seen, tg_update_offset=offset)
    return 0


# ------------------------------------------------------------------ main --

def sort_oldest_first(items: list[dict]) -> list[dict]:
    if all(i.get("created_at") for i in items):
        return sorted(items, key=lambda i: i["created_at"])
    # Search order is undocumented; assume newest/relevant first and
    # reverse so a burst is posted oldest-first as far as we can tell.
    return list(reversed(items))


def main() -> int:
    tg_token = os.environ.get("TG_BOT_TOKEN", "").strip()
    tg_channel = os.environ.get("TG_CHANNEL_ID", "").strip()
    if not DRY_RUN and (not tg_token or not tg_channel):
        # Not configured yet (secrets not added): log clearly and exit 0
        # so scheduled runs don't fail every 10 minutes in the meantime.
        log(
            "NOT CONFIGURED: TG_BOT_TOKEN and/or TG_CHANNEL_ID secrets "
            "are missing; nothing posted. Add them in repository "
            "Settings > Secrets and variables > Actions."
        )
        return 0

    if MEIGEN_MODE == "inbox":
        try:
            return run_inbox(tg_token, tg_channel)
        except SourceUnavailable as e:
            log(f"SOURCE UNAVAILABLE: {e}")
            return 0

    direct_url = os.environ.get("MEIGEN_URL", "").strip()
    if direct_url:
        ids = extract_meigen_ids(direct_url)
        ph_urls = extract_prompthero_urls(direct_url)
        if not ids and not ph_urls:
            log(f"MEIGEN_URL has no recognizable MeiGen/PromptHero link: {direct_url!r}")
            return 1
        seen = load_seen()
        items = [
            {"id": i, "media_urls": [], "prompt": "", "model": "",
             "author": "", "created_at": ""}
            for i in ids
        ] + [fetch_prompthero_item(u) for u in ph_urls]
        force = os.environ.get("MEIGEN_FORCE", "").lower() in {"1", "true", "yes"}
        log(f"Direct link mode: posting {len(items)} item(s) on request (force={force})")
        return _post_fresh(items, seen, tg_token, tg_channel, None, force=force)

    pending_offset: int | None = None
    try:
        list_url = os.environ.get("MEIGEN_LIST_URL", "").strip()
        if list_url:
            log("Discovering via MEIGEN_LIST_URL")
            items = discover_via_list_url(list_url)
        elif MEIGEN_MODE == "featured":
            seen = load_seen()
            start_offset = load_browse_offset()
            log(f"Discovering via MCP browse_gallery (Popular/featured) from offset={start_offset}")
            fresh, pending_offset, scanned = discover_featured(
                set(seen), start_offset, MAX_ITEMS_PER_RUN
            )
            log(f"Scanned {scanned} featured item(s); resume offset={pending_offset}")
            return _post_fresh(fresh, seen, tg_token, tg_channel, pending_offset)
        else:
            log(f"Discovering via MCP search_gallery query={MEIGEN_QUERY!r} pages={MEIGEN_PAGES}")
            items = discover_via_mcp(MEIGEN_QUERY, MEIGEN_PAGES)
    except SourceUnavailable as e:
        log(f"SOURCE UNAVAILABLE: {e}")
        return 0
    log(f"Discovered {len(items)} item(s)")

    seen = load_seen()
    seen_set = set(seen)
    fresh = [i for i in items if i["id"] not in seen_set]

    if not seen and not SEND_ON_FIRST_RUN and not DRY_RUN:
        # First ever run: seed instead of flooding the channel with the
        # current gallery. Set SEND_ON_FIRST_RUN=1 to post them anyway.
        save_seen([i["id"] for i in items])
        log(
            f"First run: seeded seen.json with {len(items)} id(s), "
            "posted nothing. New items will be posted from now on."
        )
        return 0

    fresh = sort_oldest_first(fresh)[:MAX_ITEMS_PER_RUN]
    return _post_fresh(fresh, seen, tg_token, tg_channel, pending_offset)


def _post_fresh(
    fresh: list[dict],
    seen: list[str],
    tg_token: str,
    tg_channel: str,
    pending_offset: int | None,
    force: bool = False,
) -> int:
    log(f"{len(fresh)} new item(s) to post")
    if not fresh:
        if pending_offset is not None and not DRY_RUN:
            save_seen(seen, pending_offset)
        return 0

    telegram = None if DRY_RUN else Telegram(tg_token, tg_channel)
    posted_hashes = load_posted_hashes()
    posted = 0
    for item in fresh:
        try:
            item = enrich(item)
        except SourceUnavailable as e:
            log(f"SOURCE UNAVAILABLE during enrich: {e}")
            break
        hashes = content_hashes(item)
        if not force and (
            item["id"] in seen or any(h in posted_hashes for h in hashes)
        ):
            # Duplicate guard shared by auto and manual posting: never
            # publish the same item/prompt twice.
            log(f"ALREADY POSTED: {item['id']} is already in the channel; skipping")
            if item["id"] not in seen:
                seen.append(item["id"])
            if not DRY_RUN:
                save_seen(seen, pending_offset, posted_hashes=posted_hashes)
            continue
        if DRY_RUN:
            segments = split_prompts(item.get("prompt") or "")
            pairs = list(zip(item["media_urls"], segments)) or [(None, segments[0])]
            for photo, segment in pairs:
                log(f"[dry-run] would post {item['id']} photo={photo}")
                log("[dry-run] caption:\n" + build_caption(item, segment))
                log("[dry-run] prompt:\n" + segment)
        else:
            assert telegram is not None
            try:
                telegram.send_item(item)
            except SourceUnavailable as e:
                log(f"TELEGRAM UNREACHABLE: {e}; will retry next run")
                break
            log(f"Posted {item['id']}")
            time.sleep(2)  # stay well under Telegram channel rate limits
        if item["id"] not in seen:
            seen.append(item["id"])
        for h in hashes:
            if h not in posted_hashes:
                posted_hashes.append(h)
        posted += 1
        if not DRY_RUN:
            save_seen(seen, posted_hashes=posted_hashes)  # no duplicates

    if pending_offset is not None and not DRY_RUN:
        save_seen(seen, pending_offset, posted_hashes=posted_hashes)
    log(f"Done. Posted {posted} item(s).")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:  # noqa: BLE001 - top-level guard for Actions logs
        log(f"FATAL: {type(exc).__name__}: {exc}")
        sys.exit(1)
