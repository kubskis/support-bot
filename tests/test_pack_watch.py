import json
import unittest
from unittest.mock import AsyncMock, patch

import pack_watch as watch


class PackWatchTests(unittest.IsolatedAsyncioTestCase):
    async def test_real_catalog(self):
        tree = {p.relative_to(watch.ROOT).as_posix(): watch.git_id(p.read_bytes())
                for p in (watch.ROOT / "design_packs").rglob("*") if p.is_file()}
        specs = json.loads((watch.ROOT / watch.CATALOG).read_bytes())
        fetch = AsyncMock()
        counts = []
        for spec in specs:
            watch.validate(spec)
            counts.append(len(await watch.artwork(spec, tree, fetch)))
        self.assertEqual(counts[:2], [200, 56])
        fetch.assert_not_awaited()

    async def test_update_and_retry(self):
        spec = dict(prefix="test", title="Example", items=[["sample.png", "⭐"]])
        data = {watch.CATALOG: json.dumps([spec]).encode()}
        settings = {}
        stickers = []
        actions = []
        notify, deliver = AsyncMock(), AsyncMock()

        async def fetch(url):
            return data[url[len(watch.RAW)+1:]]

        async def write(key, value):
            settings[key] = value

        async def api(method, fields, files=None):
            if method == "getStickerSet":
                if not stickers:
                    raise RuntimeError("STICKERSET_INVALID")
                return dict(title="Example", sticker_type="custom_emoji", stickers=stickers[:])
            actions.append(method)
            if method == "replaceStickerInSet":
                stickers.clear()
            stickers.append(dict(custom_emoji_id=str(len(actions)), file_id="old"))

        async def run():
            tree = {k: watch.git_id(v) for k, v in data.items()}
            return await watch.check(tree, 42, 123, "TestBot", fetch, api,
                                     AsyncMock(side_effect=settings.get), write, notify, deliver)

        path = "design_packs/sample.png"
        data[path] = b"bad"
        self.assertEqual(await run(), (0, 1))
        self.assertEqual(await run(), (0, 1))
        self.assertEqual(notify.await_count, 2)
        src = watch.ROOT / "design_packs/wordmark"
        data[path] = (src / "01.png").read_bytes()
        self.assertEqual(await run(), (1, 0))
        data["README.md"] = b"unrelated"
        self.assertEqual(await run(), (0, 0))
        data[path] = (src / "02.png").read_bytes()
        with patch("asyncio.sleep", AsyncMock()):
            self.assertEqual(await run(), (1, 0))
            spec["items"].append(["extra.png", "⭐"])
            data[watch.CATALOG] = json.dumps([spec]).encode()
            data["design_packs/extra.png"] = (src / "03.png").read_bytes()
            self.assertEqual(await run(), (1, 0))
        self.assertEqual(actions, ["createNewStickerSet", "replaceStickerInSet", "addStickerToSet"])
        self.assertEqual(deliver.await_count, 3)
        self.assertEqual(deliver.await_args.args[0]["ids"], ["2", "3"])

    async def test_api_outage_raw_files(self):
        async def fetch(url):
            return (watch.ROOT / url.removeprefix(watch.RAW + "/")).read_bytes()
        tree, cached = await watch.raw_snapshot(fetch)
        self.assertIn(watch.CATALOG, tree)
        self.assertEqual(await cached(watch.RAW + "/" + watch.CATALOG),
                         (watch.ROOT / watch.CATALOG).read_bytes())
        self.assertEqual(watch.ui_revision(tree), watch.ui_revision({}))
