import os
import unittest
from unittest.mock import AsyncMock, patch

import design_alphabet as pack


class DesignAlphabet(unittest.IsolatedAsyncioTestCase):
    def test_art(self):
        glyphs = pack.load()
        self.assertEqual(len(set(b for _, b in glyphs)),200)
        for c, data in glyphs:
            self.assertEqual(data[:8],b"\x89PNG\r\n\x1a\n",c)
            self.assertEqual(data[16:24],bytes.fromhex("0000006400000064"),c)
            self.assertEqual(data[25],6)
        self.assertTrue(set("ёЁяЯаАzZaA0123456789@!?№") <= set(dict(glyphs)))

    async def test_publish_resume_and_reopen(self):
        uploaded = []
        async def api(method, fields, files=None):
            if method == "getStickerSet":
                if not uploaded:
                    raise RuntimeError("Bad Request: STICKERSET_INVALID")
                return dict(title=pack.TITLE,sticker_type="custom_emoji",stickers=uploaded)
            if method == "createNewStickerSet":
                self.assertFalse(uploaded)
                self.assertNotIn("needs_repainting", fields)
                self.assertEqual(fields["title"],"fears to fathom @beb1sa")
                items = fields["stickers"]
                self.assertEqual(len(items),50)
            else:
                self.assertEqual(method,"addStickerToSet")
                items = [fields["sticker"]]
            for item in items:
                k = item["sticker"].removeprefix("attach://")
                uploaded.append(files[k][1])

        with self.assertRaises(TimeoutError):
            await pack.publish(api,1,"test",AsyncMock(side_effect=TimeoutError))
        self.assertEqual(len(uploaded),51)
        for _ in range(2):
            link = await pack.publish(api,1,"test",AsyncMock())
            self.assertEqual(link,"https://t.me/addemoji/test")
            self.assertEqual(uploaded,[b for _,b in pack.load()])

    async def test_private_delivery_once(self):
        with patch.dict(os.environ,BOT_TOKEN="12345:test"):
            import bot_app as a
        settings = {}
        async def write(k,v):
            settings[k]=v
        link = "https://t.me/addemoji/example"
        with patch.multiple(a,OWNER_ID=123,bot=AsyncMock(id=42),get_setting=AsyncMock(side_effect=settings.get),
                            set_setting=write,_bot_username=AsyncMock(return_value="TestBot")), \
             patch.object(pack,"publish",AsyncMock(return_value=link)),patch("asyncio.sleep",AsyncMock()):
            before = dict(a.EMOJI_IDS)
            await a.send_design_alphabet(automatic=True)
            await a.send_design_alphabet(automatic=True)
            a.bot.send_message.assert_awaited_once()
            self.assertEqual(a.bot.send_message.await_args.args[0],123)
            self.assertIn(link,a.bot.send_message.await_args.args[1])
            self.assertEqual(before,a.EMOJI_IDS)

    async def test_wordmark_separate_and_copyable(self):
        with patch.dict(os.environ,BOT_TOKEN="12345:test"):
            import bot_app as a
        settings = {"fears2027_delivered":"42", "fears_logo_delivered":"42"}
        async def write(k,v):
            settings[k]=v
        stickers = []
        uploaded = []
        async def api(method, fields, files=None):
            self.assertEqual(fields["name"],"fears_logo_beb1sa_by_testbot")
            if method == "getStickerSet":
                if not stickers:
                    raise RuntimeError("Bad Request: STICKERSET_INVALID")
                return dict(sticker_type="custom_emoji", title=pack.WORDMARK_TITLE,stickers=stickers[:])
            self.assertNotIn("needs_repainting",fields)
            if method == "createNewStickerSet":
                self.assertFalse(stickers)
                items = fields["stickers"]
                self.assertEqual(len(items),3)
            else:
                self.assertEqual(method,"addStickerToSet")
                items = [fields["sticker"]]
            for item in items:
                filename,data = files[item["sticker"].removeprefix("attach://")]
                self.assertEqual(data[16:26],bytes.fromhex("00000064000000640806"))
                uploaded.append(filename)
                stickers.append(dict(emoji=pack.normalized(item["emoji_list"][0]),
                                     custom_emoji_id=str(len(stickers)+1)))
        # First installation, then resume a partly upgraded legacy set.
        with self.assertRaises(TimeoutError):
            await pack.publish_wordmark(api,123,"TestBot",AsyncMock(side_effect=[None]*6+[TimeoutError()]))
        self.assertEqual(len(stickers),10)
        with patch.multiple(a,OWNER_ID=123,bot=AsyncMock(id=42),get_setting=AsyncMock(side_effect=settings.get),
                            set_setting=write,_bot_username=AsyncMock(return_value="TestBot"),_tg_call=api), \
             patch("design_alphabet.asyncio.sleep",AsyncMock()):
            before = dict(a.EMOJI_IDS)
            await a.send_design_wordmark(automatic=True)
            await a.send_design_wordmark(automatic=True)
            self.assertEqual(a.bot.send_message.await_count,5)
            link, *lines = a.bot.send_message.await_args_list
            self.assertIn("https://t.me/addemoji/fears_logo_beb1sa_by_testbot",link.args[1])
            self.assertEqual(uploaded[:3],["01.png","02.png","03.png"])
            self.assertEqual(uploaded[3:],[name for _,names in pack.layout() for name in names])
            for line, (prefix,width,rows,_,_) in zip(lines,pack.VARIANTS):
                self.assertEqual(line.args[0],123)
                self.assertEqual(line.args[1].count("\n"),rows-1)
                entities = line.kwargs["entities"]
                self.assertEqual(len(entities),width*rows)
                for i,e in enumerate(entities):
                    self.assertEqual((e.offset,e.length),(i*3+i//width,3))
                    self.assertEqual(uploaded[int(e.custom_emoji_id)-1],f"{prefix}-{i:02}.png")
            self.assertEqual(before,a.EMOJI_IDS)
            await a.send_design_wordmark()
            self.assertEqual(len(stickers),56)
