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
    def test_short_prompt_fits(self):
        caption, overflow = watcher.build_caption(
            {
                "id": "item12345",
                "prompt": "hello",
                "model": "nanobanana",
                "author": "someauthor",
            }
        )
        self.assertIn("<pre>hello</pre>", caption)
        self.assertIn("Model: nanobanana", caption)
        self.assertIn("More prompts: @promptbaank", caption)
        self.assertNotIn("MeiGen", caption)
        self.assertNotIn("someauthor", caption)
        self.assertNotIn("item12345", caption)
        self.assertEqual(caption.count("#"), 4)
        self.assertEqual(overflow, "")
        self.assertLessEqual(len(caption), 1024)

    def test_long_prompt_overflows(self):
        caption, overflow = watcher.build_caption(
            {"id": "1", "prompt": "x" * 5000, "model": "", "author": ""}
        )
        self.assertLessEqual(len(caption), 1024)
        self.assertEqual(caption.count("#"), 4)
        self.assertIn("x" * 5000, overflow)

    def test_hashtags_relevant_and_exactly_four(self):
        tags = watcher.make_hashtags(
            "cyberpunk portrait of a woman in a neon city at night"
        )
        self.assertEqual(len(tags), 4)
        self.assertIn("#Cyberpunk", tags)
        self.assertIn("#Portrait", tags)

    def test_single_photo_only(self):
        tg = watcher.Telegram.__new__(watcher.Telegram)
        tg.channel_id = "-1001"
        calls = []
        tg.call = lambda method, body: calls.append((method, body)) or {"ok": True}
        tg.send_item(
            {
                "id": "1",
                "prompt": "a cat",
                "model": "m",
                "media_urls": [
                    "https://x/1.jpg",
                    "https://x/2.jpg",
                    "https://x/3.jpg",
                ],
            }
        )
        self.assertEqual(len(calls), 1)
        method, body = calls[0]
        self.assertEqual(method, "sendPhoto")
        self.assertEqual(body["photo"], "https://x/1.jpg")
        self.assertEqual(body["parse_mode"], "HTML")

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


if __name__ == "__main__":
    unittest.main()
