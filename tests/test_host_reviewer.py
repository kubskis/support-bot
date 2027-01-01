import os
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch


class HostReviewer(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        with patch.dict(os.environ, BOT_TOKEN="12345:test", USER_SESSION_STRING=""):
            import bot_app as a
        self.a = a
        self.user = SimpleNamespace(id=11, username="applicant")
        self.client = SimpleNamespace(is_connected=lambda: True, get_entity=AsyncMock(
            return_value=a.TlUser(id=7654321, username="sakuniee")))
        self.enterContext(patch.multiple(a, bot=AsyncMock(), userbot=self.client,
            _db_one=AsyncMock(return_value=None), set_setting=AsyncMock()))

    async def test_pinned_id_and_multipart(self):
        a = self.a
        await a._host_reviewer_mention()
        self.client.get_entity.assert_awaited_once_with("@sakuniee")
        a.set_setting.assert_awaited_once_with(a._HOST_REVIEWER_KEY,"7654321")
        a._db_one.return_value = ("7654321",)
        self.client.get_entity.return_value = a.TlUser(id=1234567)
        await a._recruit_post_card("host",self.user,"Анкета",["t"*2000]*3,[])
        cards = a.bot.send_message.await_args_list
        self.assertGreater(len(cards),1)
        self.assertEqual(sum("@sakuniee" in c.args[1] for c in cards),1)
        self.assertIn('href="tg://user?id=7654321">@sakuniee',cards[-1].args[1])
        self.assertIsNotNone(cards[-1].kwargs["reply_markup"])
        self.assertEqual(cards[-1].args[0],a.ADMIN_CHAT_ID)
        self.client.get_entity.assert_awaited_once()

    async def test_no_ping_for_copy_or_other_role(self):
        a = self.a
        await a._recruit_post_card("host",self.user,"Копия",[],[],recipient=99)
        await a._recruit_post_card("actor",self.user,"Анкета",[],[])
        self.assertNotIn("sakuniee",str(a.bot.send_message.await_args_list))
        self.client.get_entity.assert_not_awaited()

    async def test_no_userbot(self):
        a = self.a
        with patch.object(a,"userbot",None):
            await a._recruit_post_card("host",self.user,"Анкета",[],[])
        self.assertIn("@sakuniee",a.bot.send_message.await_args.args[1])
        a.set_setting.assert_not_awaited()

    async def test_rejected_link(self):
        a = self.a
        a.bot.send_message.side_effect = [a.TelegramBadRequest(method=None,message="invalid user"),"ok"]
        self.assertEqual(await a._recruit_post_card("host",self.user,"Анкета",[],[]),"ok")
        self.assertNotIn("tg://",a.bot.send_message.await_args.args[1])
        self.assertIn("@sakuniee",a.bot.send_message.await_args.args[1])
