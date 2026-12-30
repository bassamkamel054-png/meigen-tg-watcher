import json
import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import watcher  # noqa: E402


class TestNormalize(unittest.TestCase):
    def test_gallery_item(self):
        item = watcher.normalize_item(
            {
                "id": "abc",
                "text": "a cat",
                "media_urls": ["https://images.meigen.ai/x.jpg"],
                "model": "nanobanana",
                "author_username": "someone",
                "created_at": "2026-12-28T00:00:00Z",
            }
        )
        self.assertEqual(item["id"], "abc")
        self.assertEqual(item["prompt"], "a cat")
        self.assertEqual(item["media_urls"], ["https://images.meigen.ai/x.jpg"])

    def test_non_item_rejected(self):
        self.assertIsNone(watcher.normalize_item({"foo": "bar"}))

    def test_hash_id_fallback(self):
        item = watcher.normalize_item(
            {"prompt": "p", "thumbnail_url": "https://x.test/a.png"}
        )
        self.assertTrue(item["id"].startswith("sha256:"))


class TestParsing(unittest.TestCase):
    def test_sse_body(self):
        raw = 'event: message\ndata: {"jsonrpc":"2.0","result":{"ok":true}}\n\n'
        self.assertEqual(watcher.parse_maybe_sse(raw)["result"], {"ok": True})

    def test_extract_nested_and_text_json(self):
        payload = {
            "result": {
                "content": [
                    {
                        "type": "text",
                        "text": json.dumps(
                            [{"id": "1", "text": "p", "media_urls": ["https://x/a.jpg"]}]
                        ),
                    }
                ]
            }
        }
        items = []
        watcher.extract_items(payload, items, set())
        self.assertEqual([i["id"] for i in items], ["1"])


class TestCaption(unittest.TestCase):
    def test_caption_structure(self):
        caption = watcher.build_caption(
            {"id": "item12345", "model": "gptimage", "author": "someauthor"},
            "a cyberpunk portrait",
        )
        lines = caption.split("\n")
        self.assertEqual(lines[0], "📝 Full prompt below 👇")
        self.assertEqual(lines[1], "")
        self.assertEqual(lines[2], "🤖 Model: gptimage")
        self.assertEqual(lines[3], "")
        self.assertEqual(lines[4].count("#"), 4)
        self.assertEqual(lines[5], "")
        self.assertEqual(lines[6], "More prompts: @promptbaank")
        self.assertNotIn("MeiGen", caption)
        self.assertNotIn("someauthor", caption)
        self.assertNotIn("item12345", caption)
        self.assertLessEqual(len(caption), 1024)

    def test_hashtags_relevant_and_exactly_four(self):
        tags = watcher.make_hashtags(
            "cyberpunk portrait of a woman in a neon city at night"
        )
        self.assertEqual(len(tags), 4)
        self.assertIn("#Cyberpunk", tags)
        self.assertIn("#Portrait", tags)

    def test_split_prompts(self):
        text = "Prompt 1 – Day scene\na sunny studio\n\nPrompt 2 – Night\na neon studio"
        parts = watcher.split_prompts(text)
        self.assertEqual(len(parts), 2)
        self.assertIn("sunny", parts[0])
        self.assertNotIn("neon", parts[0])
        self.assertIn("neon", parts[1])
        self.assertEqual(watcher.split_prompts("just one prompt"), ["just one prompt"])

    def _fake_tg(self):
        tg = watcher.Telegram.__new__(watcher.Telegram)
        tg.channel_id = "-1001"
        calls = []
        tg.call = lambda method, body: calls.append((method, body)) or {"ok": True}
        return tg, calls

    def test_one_photo_one_prompt_only(self):
        tg, calls = self._fake_tg()
        tg.send_item(
            {
                "id": "1",
                "prompt": "Prompt 1\nfirst\n\nPrompt 2\nsecond",
                "model": "m",
                "media_urls": ["https://x/1.jpg"],
            }
        )
        self.assertEqual([c[0] for c in calls], ["sendPhoto", "sendMessage"])
        self.assertIn("first", calls[1][1]["text"])
        self.assertNotIn("second", calls[1][1]["text"])
        self.assertIn("<pre>", calls[1][1]["text"])

    def test_two_photos_two_prompts_separate_posts(self):
        tg, calls = self._fake_tg()
        tg.send_item(
            {
                "id": "1",
                "prompt": "Prompt 1\nfirst\n\nPrompt 2\nsecond",
                "model": "m",
                "media_urls": ["https://x/1.jpg", "https://x/2.jpg"],
            }
        )
        self.assertEqual(
            [c[0] for c in calls],
            ["sendPhoto", "sendMessage", "sendPhoto", "sendMessage"],
        )
        self.assertEqual(calls[0][1]["photo"], "https://x/1.jpg")
        self.assertIn("first", calls[1][1]["text"])
        self.assertEqual(calls[2][1]["photo"], "https://x/2.jpg")
        self.assertIn("second", calls[3][1]["text"])

    def test_photo_url_failure_uploads_compressed_photo(self):
        tg = watcher.Telegram.__new__(watcher.Telegram)
        tg.channel_id = "-1001"
        calls = []

        def fake_call(method, body):
            calls.append((method, body))
            if method == "sendPhoto":
                raise RuntimeError("Telegram sendPhoto failed: HTTP 400 file is too big")
            return {"ok": True}

        tg.call = fake_call
        tg.send_photo_upload = lambda url, caption: calls.append(
            ("sendPhotoUpload", {"photo": url, "caption": caption})
        )
        tg.send_item(
            {
                "id": "1",
                "prompt": "a robot in a forest",
                "model": "midjourney",
                "media_urls": ["https://x/big.png"],
            }
        )
        self.assertEqual(
            [c[0] for c in calls],
            ["sendPhoto", "sendPhotoUpload", "sendMessage"],
        )

    def test_prepare_photo_bytes_shrinks_png(self):
        import io as _io

        from PIL import Image

        buf = _io.BytesIO()
        Image.new("RGB", (3000, 3000), (200, 30, 30)).save(buf, "PNG")
        out = watcher.prepare_photo_bytes(buf.getvalue())
        self.assertLessEqual(len(out), 4_500_000)
        img = Image.open(_io.BytesIO(out))
        self.assertEqual(img.format, "JPEG")
        self.assertLessEqual(max(img.size), 2560)

    def test_chunk_text(self):
        chunks = watcher.chunk_text("a\n" * 3000, 4000)
        self.assertTrue(all(len(c) <= 4000 for c in chunks))
        self.assertGreater(len(chunks), 1)

class TestSort(unittest.TestCase):
    def test_oldest_first_by_created_at(self):
        items = [
            {"id": "new", "created_at": "2026-12-28T10:00:00Z"},
            {"id": "old", "created_at": "2026-12-28T09:00:00Z"},
        ]
        self.assertEqual(
            [i["id"] for i in watcher.sort_oldest_first(items)], ["old", "new"]
        )


class TestFeatured(unittest.TestCase):
    def test_sse_split_payload(self):
        raw = 'event: message\ndata: {"result": {"content": [{"type": "text", "text": "line1\nline2"}]}}\n\n'
        parsed = watcher.parse_maybe_sse(raw)
        self.assertEqual(
            parsed["result"]["content"][0]["text"], "line1\nline2"
        )

    def test_preview_url_item(self):
        item = watcher.normalize_item(
            {"id": "9", "title": "t", "previewUrl": "https://x/p.jpg", "model": "GPT Image"}
        )
        self.assertEqual(item["media_urls"], ["https://x/p.jpg"])

    def test_discover_featured_walks_pages(self):
        pages = {
            0: (["a", "b"], 6, True),
            6: (["c", "d"], 12, True),
        }
        watcher._mcp_session = lambda: {}
        def fake_tool(headers, call_id, name, args):
            ids, nxt, more = pages[args["offset"]]
            import json as _json
            return {"content": [{"type": "text", "text": _json.dumps({
                "collection": "featured", "hasMore": more, "nextOffset": nxt,
                "gallery": [{"id": i, "previewUrl": f"https://x/{i}.jpg"} for i in ids],
            })}]}
        watcher._mcp_tool = fake_tool
        fresh, offset, scanned = watcher.discover_featured({"a", "b"}, 0, 1)
        self.assertEqual([i["id"] for i in fresh], ["c"])
        self.assertEqual(offset, 6)
        self.assertEqual(scanned, 4)


class TestInbox(unittest.TestCase):
    def test_prompthero_parse(self):
        page = (
            '<meta name="description" content="Midjourney 6 prompt · for '
            'photography · &quot;a cat&quot; · 10 views">'
            '<meta property="og:image" content="https://cdn.prompthero.com/x.png">'
            '<div class="bg-muted/50 rounded-lg px-4 py-3"><div '
            'class="font-semibold"><span><a href="/search?q=a%20cat">a cat,</a>'
            '<a href="/search?q=--ar%2011"> --ar 1:1</a></span></div></div>'
        )
        item = watcher.parse_prompthero_page(
            page, "https://prompthero.com/prompt/abc123-midjourney-a-cat"
        )
        self.assertEqual(item["id"], "prompthero:abc123")
        self.assertEqual(item["model"], "Midjourney 6")
        self.assertEqual(item["prompt"], "a cat, --ar 1:1")
        self.assertEqual(item["media_urls"], ["https://cdn.prompthero.com/x.png"])
        item2 = watcher.parse_prompthero_page(
            page.replace(
                "https://cdn.prompthero.com/x.png",
                "https://cdn.prompthero.com/abc123xyz-midjourney-a-cat.png",
            ),
            "https://prompthero.com/prompt/abc123-midjourney-a-cat",
        )
        self.assertEqual(
            item2["media_urls"],
            ["https://img.prompthero.com/abc123xyz/1080.webp"],
        )
        self.assertEqual(
            watcher.extract_prompthero_urls(
                "see https://prompthero.com/prompt/abc123-midjourney-a-cat ok"
            ),
            ["https://prompthero.com/prompt/abc123-midjourney-a-cat"],
        )

    def test_extract_ids(self):
        text = "https://www.meigen.ai/gallery/2109123213351632977 and community_554a5031-3429-4603-8df6-ad131074d01d"
        self.assertEqual(
            watcher.extract_meigen_ids(text),
            ["2109123213351632977", "community_554a5031-3429-4603-8df6-ad131074d01d"],
        )
        self.assertEqual(watcher.extract_meigen_ids("hello"), [])


if __name__ == "__main__":
    unittest.main()
