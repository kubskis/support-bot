import json
import unittest
from unittest.mock import AsyncMock, patch

import pack_watch as watch


class Migration(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.spec = dict(
            prefix="alphabet",
            title="Alphabet",
            keys=["А", "Б", "а", "б"],
            order=["А", "а", "Б", "б"],
            items=[[f"{i}.png", "🔠"] for i in range(4)],
        )
        self.data = {
            "design_packs/"
            + path: (watch.ROOT / "design_packs/wordmark/01.png").read_bytes()
            + bytes([i])
            for i, (path, _) in enumerate(self.spec["items"])
        }
        self.ids = ["0", "1", "2", "3"]
        self.key = watch.state_key(42, "alphabet")
        self.old = watch.hashes([("🔠", v) for v in self.data.values()])
        self.settings = {self.key: json.dumps(dict(ids=self.ids, hashes=self.old))}
        self.calls = []
        self.fail = None
        self.deliver = AsyncMock()

    async def api(self, method, fields, files=None):
        if method == "getStickerSet":
            return dict(
                title="Alphabet",
                sticker_type="custom_emoji",
                stickers=[dict(custom_emoji_id=i, file_id="f" + i) for i in self.ids],
            )
        self.calls.append(method)
        if method == "replaceStickerInSet":
            i = self.ids.index(fields["old_sticker"][1:])
            self.ids[i] += "new"
        elif method == "setStickerPositionInSet":
            cid = fields["sticker"][1:]
            self.ids.remove(cid)
            self.ids.insert(fields["position"], cid)
        else:
            raise AssertionError(method)
        if method == self.fail:
            self.fail = None
            raise TimeoutError()

    async def sync(self, manual=False):
        self.data[watch.CATALOG] = json.dumps([self.spec]).encode()

        async def fetch(url):
            return self.data[url.removeprefix(watch.RAW + "/")]

        async def write(key, value):
            self.settings[key] = value

        with patch("asyncio.sleep", AsyncMock()):
            return await watch.check(
                {k: watch.git_id(v) for k, v in self.data.items()},
                42,
                123,
                "testbot",
                fetch,
                self.api,
                AsyncMock(side_effect=self.settings.get),
                write,
                AsyncMock(),
                self.deliver,
                manual=manual,
            )

    async def test_lost_replace_and_move_responses(self):
        self.data["design_packs/2.png"] += b"new"
        self.fail = "replaceStickerInSet"
        self.assertEqual(await self.sync(), (0, 1))
        self.fail = "setStickerPositionInSet"
        self.assertEqual(await self.sync(), (0, 1))
        self.deliver.assert_not_awaited()
        self.assertEqual(await self.sync(), (1, 0))
        self.assertEqual(await self.sync(), (0, 0))
        self.assertEqual(self.calls, ["replaceStickerInSet", "setStickerPositionInSet"])
        self.assertEqual(self.ids, ["0", "2new", "1", "3"])
        self.assertEqual(self.deliver.await_args.args[0]["ids"], self.ids)
        self.data["design_packs/1.png"] += b"new"
        self.assertEqual(await self.sync(), (1, 0))
        self.assertEqual(self.ids, ["0", "2new", "1new", "3"])

    async def test_unknown_ids_stop_before_changes(self):
        self.ids[0] = "unknown"
        self.assertEqual(await self.sync(), (0, 1))
        self.settings.clear()
        self.assertEqual(await self.sync(), (0, 1))
        self.assertFalse(self.calls)

    async def test_bad_order(self):
        self.spec["order"][0] = "Б"
        self.assertEqual(await self.sync(), (0, 1))
        self.assertFalse(self.calls)

    def test_catalog(self):
        catalog = json.loads((watch.ROOT / watch.CATALOG).read_bytes())
        legacy = json.loads((watch.ROOT / "design_packs/catalog.json").read_bytes())
        self.assertEqual(len({s["prefix"] for s in catalog}), len(catalog))
        self.assertEqual(catalog[1], legacy[1])
        for a, b in zip(catalog, legacy):
            if "keys" not in a:
                continue
            watch.validate(a)
            self.assertEqual(len(a["keys"]), 200)
            self.assertEqual(a["order"][12:14], ["Ё", "ё"])
            self.assertEqual(a["order"][66:70], list("AaBb"))
            self.assertEqual(
                a["order"][118:138],
                [x for i in range(10) for x in (str(i), f"small:{i}")],
            )
            changes = sum(x != y for x, y in zip(a["items"], b["items"]))
            self.assertEqual(
                changes,
                {"fears_to_fathom_beb1sa": 10, "pink_beb1sa": 138}.get(a["prefix"], 0),
            )

    def test_interrupted_legacy_glamour(self):
        import paired_packs

        old = json.loads((watch.ROOT / "design_packs/catalog.json").read_bytes())[-1]
        tree = {
            p.relative_to(watch.ROOT).as_posix(): watch.git_id(p.read_bytes())
            for p in (watch.ROOT / "design_packs").glob("glamour-*.zip")
        }
        import asyncio

        tiles = asyncio.run(watch.artwork(old, tree, AsyncMock()))
        ids = list(map(str, range(200)))
        previous = dict(ids=ids, hashes=watch.hashes(tiles))
        stickers = [
            dict(custom_emoji_id="new" + cid if i < 98 else cid, emoji=tiles[i][0])
            for i, cid in enumerate(ids)
        ]
        self.assertEqual(paired_packs.interrupted_glamour(old, previous, stickers), 98)
        stickers[130], stickers[131] = stickers[131], stickers[130]
        self.assertEqual(paired_packs.interrupted_glamour(old, previous, stickers), 0)

    async def test_full_migration_and_second_pass(self):
        tree = {
            p.relative_to(watch.ROOT).as_posix(): watch.git_id(p.read_bytes())
            for p in (watch.ROOT / "design_packs").rglob("*")
            if p.is_file()
        }
        specs = json.loads((watch.ROOT / watch.CATALOG).read_bytes())
        legacy = json.loads((watch.ROOT / "design_packs/catalog.json").read_bytes())
        settings, packs = {}, {}
        calls = []
        for spec in legacy:
            prefix = spec["prefix"]
            tiles = await watch.artwork(spec, tree, AsyncMock())
            ids = [f"{prefix}:{i}" for i in range(len(tiles))]
            packs[prefix] = ids
            sources = {watch.file_path(path) for path, _ in spec["items"]}
            revision = watch.digest([spec, {k: tree[k] for k in sources}])
            settings[watch.state_key(42, prefix)] = json.dumps(
                dict(
                    revision=revision,
                    ids=ids,
                    hashes=watch.hashes(tiles),
                    title=spec["title"],
                )
            )

        async def api(method, fields, files=None):
            if method == "getStickerSet":
                prefix = fields["name"].split("_by_")[0]
                title = next(s["title"] for s in specs if s["prefix"] == prefix)
                return dict(
                    title=title,
                    sticker_type="custom_emoji",
                    stickers=[
                        dict(file_id=i, custom_emoji_id=i) for i in packs[prefix]
                    ],
                )
            calls.append(method)
            cid = fields.get("old_sticker") or fields["sticker"]
            ids = packs[cid.split(":")[0]]
            if method == "replaceStickerInSet":
                ids[ids.index(cid)] = cid + "new"
            elif method == "setStickerPositionInSet":
                ids.remove(cid)
                ids.insert(fields["position"], cid)
            else:
                raise AssertionError(method)

        async def write(k, v):
            settings[k] = v

        with patch("asyncio.sleep", AsyncMock()):
            for result in ((5, 0), (0, 0)):
                self.assertEqual(
                    await watch.check(
                        tree,
                        42,
                        123,
                        "testbot",
                        AsyncMock(),
                        api,
                        AsyncMock(side_effect=settings.get),
                        write,
                        AsyncMock(),
                        AsyncMock(),
                    ),
                    result,
                )
        self.assertEqual(calls.count("replaceStickerInSet"), 148)
        for spec in specs:
            if "keys" in spec:
                self.assertEqual(
                    [
                        spec["keys"][int(cid.split(":")[1].removesuffix("new"))]
                        for cid in packs[spec["prefix"]]
                    ],
                    spec["order"],
                )

    async def test_manual_check_verifies_cached_revision(self):
        self.assertEqual(await self.sync(), (1, 0))
        self.calls.clear()
        self.ids[:] = ["0", "1", "2", "3"]
        self.assertEqual(await self.sync(), (0, 0))
        self.assertFalse(self.calls)
        self.assertEqual(await self.sync(manual=True), (1, 0))
        self.assertEqual(self.ids, ["0", "2", "1", "3"])
        self.assertEqual(self.calls, ["setStickerPositionInSet"])
        self.calls.clear()
        self.assertEqual(await self.sync(manual=True), (0, 0))
        self.ids[0] = "unknown"
        self.assertEqual(await self.sync(manual=True), (0, 1))
        self.assertFalse(self.calls)

    async def test_glamour_restore_after_lost_response_at_120(self):
        tree = {
            p.relative_to(watch.ROOT).as_posix(): watch.git_id(p.read_bytes())
            for p in (watch.ROOT / "design_packs").glob("glamour-*.zip")
        }
        spec = json.loads((watch.ROOT / watch.CATALOG).read_bytes())[-1]
        tiles = await watch.artwork(spec, tree, AsyncMock())
        import paired_packs

        self.assertIn(watch.digest(watch.hashes(tiles)), paired_packs.LEGACY_GLAMOUR)
        ivory = dict(
            spec,
            items=[
                [f"glamour-ivory.zip!{i:03}.png", tag]
                for i, (_, tag) in enumerate(spec["items"])
            ],
        )
        old = watch.hashes(await watch.artwork(ivory, tree, AsyncMock()))
        glyphs = {k: [str(i), old[i]] for i, k in enumerate(spec["keys"])}
        self.ids = [glyphs[k][0] for k in spec["order"]]
        expected = [cid + "new" for cid in self.ids]
        journal = {}

        async def save(data):
            nonlocal journal
            journal = json.loads(json.dumps(data))

        async def api(method, fields, files=None):
            if method == "replaceStickerInSet":
                i = int(fields["old_sticker"][1:])
                self.assertEqual(next(iter(files.values()))[1], tiles[i][1])
                if len(self.calls) == 119:
                    self.fail = method
            result = await self.api(method, fields, files)
            if result:
                result["title"] = spec["title"]
            return result

        async def run():
            return await watch.publish(
                api,
                123,
                "glamour_beb1sa_by_testbot",
                spec,
                tiles,
                dict(glyphs=glyphs),
                journal,
                save,
            )

        with patch("asyncio.sleep", AsyncMock()):
            with self.assertRaises(TimeoutError):
                await run()
            self.assertEqual(len(self.calls), 120)
            state = await run()
        self.assertEqual(state["ids"], expected)
        self.assertEqual(self.calls, ["replaceStickerInSet"] * 200)

    async def test_pink_letters_and_digits_only(self):
        tree = {
            p.relative_to(watch.ROOT).as_posix(): watch.git_id(p.read_bytes())
            for p in (watch.ROOT / "design_packs").glob("pink*.zip")
        }

        def pink(path):
            return next(
                a
                for a in json.loads((watch.ROOT / path).read_bytes())
                if a["prefix"] == "pink_beb1sa"
            )

        current = pink(watch.CATALOG)
        old = pink("design_packs/catalog.json")
        tiles = await watch.artwork(current, tree, AsyncMock())
        original = await watch.artwork(old, tree, AsyncMock())
        self.assertEqual(len(set(raw for _, raw in tiles)), 200)
        for key, before, after in zip(current["keys"], original, tiles, strict=True):
            self.assertEqual(before[0], after[0])
            self.assertEqual(before != after, key.isalnum() or key.startswith("small:"))
