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
        settings = {"fears2027_delivered":"42"}
        async def write(k,v):
            settings[k]=v
        stickers = [dict(emoji=m.replace("\ufe0f",""),custom_emoji_id=str(i))
                    for i,m in enumerate(pack.MARKS,1)]
        response = dict(sticker_type="custom_emoji",title=pack.WORDMARK_TITLE,stickers=stickers[::-1])
        api = AsyncMock(side_effect=[RuntimeError("STICKERSET_INVALID"),True,response,response])
        with patch.multiple(a,OWNER_ID=123,bot=AsyncMock(id=42),get_setting=AsyncMock(side_effect=settings.get),
                            set_setting=write,_bot_username=AsyncMock(return_value="TestBot"),_tg_call=api):
            before = dict(a.EMOJI_IDS)
            await a.send_design_wordmark(automatic=True)
            await a.send_design_wordmark(automatic=True)
            self.assertEqual(a.bot.send_message.await_count,2)
            link, line = a.bot.send_message.await_args_list
            self.assertIn("https://t.me/addemoji/fears_logo_beb1sa_by_testbot",link.args[1])
            self.assertEqual(line.args,(123,"".join(pack.MARKS)))
            self.assertEqual([(e.offset,e.length,e.custom_emoji_id) for e in line.kwargs["entities"]],
                             [(0,3,"1"),(3,3,"2"),(6,3,"3")])
            self.assertEqual(before,a.EMOJI_IDS)
            method, fields, files = api.await_args_list[1].args
            self.assertEqual(method,"createNewStickerSet")
            self.assertNotIn("needs_repainting",fields)
            self.assertEqual(len(files),3)
            for i, sticker in enumerate(fields["stickers"],1):
                filename,data = files[sticker["sticker"].removeprefix("attach://")]
                self.assertEqual(filename,f"{i:02}.png")
                self.assertEqual(data[16:26],bytes.fromhex("00000064000000640806"))
            await a.send_design_wordmark()
            self.assertEqual(api.await_count,4)
