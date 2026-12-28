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
import json
import os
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
MAX_ITEMS_PER_RUN = int(os.environ.get("MAX_ITEMS_PER_RUN", "10"))
MEIGEN_QUERY = os.environ.get("MEIGEN_QUERY", "ai art")
MEIGEN_PAGES = max(1, int(os.environ.get("MEIGEN_PAGES", "1")))
DRY_RUN = os.environ.get("DRY_RUN", "").lower() in {"1", "true", "yes"}
SEND_ON_FIRST_RUN = os.environ.get("SEND_ON_FIRST_RUN", "").lower() in {
    "1",
    "true",
    "yes",
}
USER_AGENT = "meigen-tg-watcher/1.0 (+https://www.meigen.ai)"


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
    """Parse a JSON body or a Streamable-HTTP SSE body (data: lines)."""
    raw = raw.strip()
    if not raw:
        return {}
    try:
        parsed = json.loads(raw)
        return parsed if isinstance(parsed, dict) else {"_list": parsed}
    except json.JSONDecodeError:
        pass
    last: dict = {}
    for line in raw.splitlines():
        line = line.strip()
        if line.startswith("data:"):
            payload = line[5:].strip()
            if payload and payload != "[DONE]":
                try:
                    obj = json.loads(payload)
                    if isinstance(obj, dict):
                        last = obj
                except json.JSONDecodeError:
                    continue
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
            extract_items(json.loads(node), out, seen_ids)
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
    for key in ("thumbnail_url", "thumbnailUrl", "image_url", "imageUrl", "url"):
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
    if item["id"].startswith("sha256:"):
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


def save_seen(seen: list[str]) -> None:
    trimmed = seen[-SEEN_LIMIT:]
    payload = {
        "version": 1,
        "updated_at": datetime.now(timezone.utc).isoformat(),
        "seen": trimmed,
    }
    tmp = SEEN_PATH.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=1), encoding="utf-8")
    tmp.replace(SEEN_PATH)


# -------------------------------------------------------------- telegram --

class Telegram:
    def __init__(self, token: str, channel_id: str) -> None:
        self._base = f"https://api.telegram.org/bot{token}"
        self.channel_id = channel_id

    def call(self, method: str, body: dict) -> dict:
        for attempt in range(4):
            status, payload, _ = http_json(
                "POST", f"{self._base}/{method}", body=body, timeout=60
            )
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

    def send_item(self, item: dict) -> None:
        caption, full_prompt = build_caption(item)
        media = item["media_urls"]
        if not media:
            self.call(
                "sendMessage",
                {"chat_id": self.channel_id, "text": caption[:4096]},
            )
        elif len(media) == 1:
            try:
                self.call(
                    "sendPhoto",
                    {
                        "chat_id": self.channel_id,
                        "photo": media[0],
                        "caption": caption[:1024],
                    },
                )
            except RuntimeError as e:
                log(f"sendPhoto failed ({e}); falling back to a text message")
                self.call(
                    "sendMessage",
                    {
                        "chat_id": self.channel_id,
                        "text": (caption + "\n" + media[0])[:4096],
                    },
                )
        else:
            group = [
                {"type": "photo", "media": url} for url in media[:10]
            ]
            group[0]["caption"] = caption[:1024]
            self.call(
                "sendMediaGroup",
                {"chat_id": self.channel_id, "media": group},
            )
        if full_prompt:
            for chunk in chunk_text(full_prompt, 4000):
                self.call(
                    "sendMessage",
                    {"chat_id": self.channel_id, "text": chunk},
                )
                time.sleep(1)


def build_caption(item: dict) -> tuple[str, str]:
    """Return (caption <=1024 chars, overflow prompt text or '')."""
    header_bits = ["🎨 MeiGen"]
    if item.get("model"):
        header_bits.append(f"Model: {item['model']}")
    if item.get("author"):
        header_bits.append(f"Author: {item['author']}")
    header = " | ".join(header_bits) + f"\nID: {item['id']}\n\nPrompt:\n"
    prompt = item.get("prompt") or "(no prompt available)"
    caption = header + prompt
    if len(caption) <= 1024:
        return caption, ""
    room = 1024 - len(header) - len("\n… (full prompt in the next message)")
    short = header + prompt[: max(room, 0)].rstrip() + "\n… (full prompt in the next message)"
    return short, f"📝 Full prompt — ID: {item['id']}\n\n{prompt}"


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

    try:
        list_url = os.environ.get("MEIGEN_LIST_URL", "").strip()
        if list_url:
            log("Discovering via MEIGEN_LIST_URL")
            items = discover_via_list_url(list_url)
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
    log(f"{len(fresh)} new item(s) to post")
    if not fresh:
        return 0

    telegram = None if DRY_RUN else Telegram(tg_token, tg_channel)
    posted = 0
    for item in fresh:
        try:
            item = enrich(item)
        except SourceUnavailable as e:
            log(f"SOURCE UNAVAILABLE during enrich: {e}")
            break
        if DRY_RUN:
            caption, _ = build_caption(item)
            log(f"[dry-run] would post {item['id']} media={item['media_urls']}")
            log("[dry-run] caption:\n" + caption)
        else:
            assert telegram is not None
            telegram.send_item(item)  # raises on failure; progress saved below
            log(f"Posted {item['id']}")
            time.sleep(2)  # stay well under Telegram channel rate limits
        seen.append(item["id"])
        posted += 1
        if not DRY_RUN:
            save_seen(seen)  # persist after each success: no duplicates

    log(f"Done. Posted {posted} item(s).")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:  # noqa: BLE001 - top-level guard for Actions logs
        log(f"FATAL: {type(exc).__name__}: {exc}")
        sys.exit(1)
