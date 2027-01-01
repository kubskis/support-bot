import json
import os
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

from aiogram.methods import SendMessage, SendMediaGroup, AnswerCallbackQuery
from aiogram.types import InputMediaPhoto, InputMediaVideo, MessageEntity
from aiogram.exceptions import TelegramBadRequest


class TextEmoji(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        with patch.dict(os.environ, BOT_TOKEN="12345:test", USER_SESSION_STRING=""):
            import bot_app as a
        self.a = a
        self.enterContext(patch.multiple(a, TEXT_EMOJI_ON=True, BUTTON_ICONS_ON=True))
        self.addCleanup(a._clear_pack_ids)
        self.ids = {g:str(i) for i,g in enumerate(sorted(a._TEXT_ONLY_GLYPHS),100)}
        a._apply_pack_ids(self.ids)

    def test_artwork(self):
        root = Path(__file__).resolve().parents[1] / "emoji_pack"
        for animated in (False, True):
            seen = set()
            for folder in ("main","color"):
                path = root / (("a_" if animated else "") + folder)
                manifest = json.loads((path / "manifest.json").read_text())
                for name, glyphs in manifest["icons"].items():
                    for g in set(glyphs) & self.ids.keys():
                        self.assertNotIn(g,seen)
                        seen.add(g)
                        self.assertTrue((root / "svg" / folder / (name+".svg")).is_file())
                        data = (path / (name+(".webm" if animated else ".png"))).read_bytes()
                        if animated:
                            self.assertIn(b"V_VP9",data)
                            self.assertLess(len(data),256*1024)
                        else:
                            self.assertEqual(data[16:24],bytes.fromhex("0000006400000064"))
            self.assertEqual(seen,set("🎄🥳🎆📂❔🟠🟡🈵") if animated else set(self.ids))

    def test_messages_and_exclusions(self):
        a = self.a
        for g, cid in self.ids.items():
            text = g + " A < B"
            result, used = a._convert_request(SendMessage(chat_id=1,text=text))
            self.assertTrue(used)
            self.assertIn(f'emoji-id="{cid}"', result.text)
            self.assertIn("A &lt; B",result.text)
            self.assertEqual(a.IB(text,callback_data="ok").text,text)
        text = "<code>📦</code> <pre>❔</pre> " + a.NT("🥳")
        self.assertEqual(a._conv_str(text,"html")[0],a.strip_nt(text))
        popup = AnswerCallbackQuery(callback_query_id="x",text="📂")
        self.assertEqual(a._convert_request(popup)[0].text,"📂")
        rich = SendMessage(chat_id=1,text="📂",entities=[MessageEntity(type="bold",offset=0,length=2)])
        self.assertEqual(a._convert_request(rich)[0],rich)

    async def test_premium_rejected(self):
        a = self.a
        msg = SendMessage(chat_id=1,text=a.ICON_CHECK+" <b>OK</b>",parse_mode="HTML")
        send = AsyncMock(side_effect=[TelegramBadRequest(method=msg,message="CUSTOM_EMOJI_INVALID"),"sent"])
        self.assertEqual(await a.TgpMiddleware()(send,None,msg),"sent")
        self.assertEqual(send.await_args.args[1].text,"✅ <b>OK</b>")
        self.assertFalse(a.TEXT_EMOJI_ON)
        self.assertEqual(a._conv_str("🆔 "+a.ICON_CHECK,"html")[0],"🆔 ✅")

    async def test_album_retry(self):
        a = self.a
        media = [InputMediaPhoto(media="p",caption="📦"),
                 InputMediaVideo(media="v",caption=a.ICON_WARN,parse_mode="HTML")]
        group = SendMediaGroup(chat_id=1,media=media)
        send = AsyncMock(side_effect=[TelegramBadRequest(method=group,message="emoji"),"ok"])
        await a.TgpMiddleware()(send,None,group)
        self.assertIn("<tg-emoji",send.await_args_list[0].args[1].media[0].caption)
        self.assertEqual([x.caption for x in send.await_args.args[1].media],["📦","⚠️"])

    async def test_partial_sync_and_preference(self):
        a = self.a
        settings = {"emoji_pack_ids":'{"🆔":"123"}',"emoji_pack_ids_anim":'{"🎆":"99"}'}
        async def save(k,v):
            settings[k] = v
        with patch.multiple(a, _http_get=AsyncMock(return_value=["main","color"]),
                _sync_one=AsyncMock(side_effect=[RuntimeError(),("ok",{"🟡":"987"},1,0,False)]),
                _get_setting_raw=AsyncMock(side_effect=settings.get),set_setting=save,_pack_last=(0,0)):
            await a.sync_emoji_pack()
            self.assertEqual([a.EMOJI_IDS[g] for g in "🆔🎆🟡"],["123","99","987"])
            self.assertEqual(a._BUTTON_IDS,a.EMOJI_IDS_ORIG)
            a._clear_pack_ids()
            settings["emoji_pack_on"]="0"
            await a.load_emoji_pack_setting()
            self.assertNotIn("🆔",a.EMOJI_IDS)
