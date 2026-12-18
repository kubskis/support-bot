import os
import unittest
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, patch


class TeamInvites(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.enterContext(patch.dict(os.environ, BOT_TOKEN="12345:test", USER_SESSION_STRING="",
                                     TEAM_CHAT_ID="-111", TEAM_CHAT_ID_ACTOR="-222"))
        import bot_app as a
        self.a = a
        self.bot = self.enterContext(patch.object(a, "bot", AsyncMock()))
        self.send = self.enterContext(patch.object(a, "_send_retry", AsyncMock()))
        self.enterContext(patch.object(a, "alog", AsyncMock()))
        self.link = self.enterContext(patch.object(a, "_make_team_link", AsyncMock(return_value=("https://test", ""))))
        self.call = NS(from_user=NS(id=10, full_name="Staff"), message=NS(chat=NS(id=-1), message_id=42))
        self.app = NS(id=8, uid=77, kind="actor", name="User", username=None)

    async def test_existing_member(self):
        for status in ("member", "creator", "administrator", "restricted"):
            self.bot.get_chat_member.return_value = NS(status=status, is_member=True)
            await self.a._notify_decision(self.call, self.app, True)
            self.bot.get_chat_member.assert_awaited_with(-222, 77)
            self.assertIn("общая группа", self.send.await_args_list[-2].args[1])
            self.assertIn("Уже в группе", self.send.await_args.args[1])
            self.link.assert_not_awaited()

    async def test_absent(self):
        self.bot.get_chat_member.return_value = NS(status="restricted", is_member=False)
        await self.a._notify_decision(self.call, self.app, True)
        self.link.assert_awaited_once_with("actor", 77)
        self.assertIn("https://test", self.send.await_args_list[0].args[1])

    async def test_failed_check(self):
        self.bot.get_chat_member.side_effect = TimeoutError()
        await self.a._notify_decision(self.call, self.app, True)
        self.link.assert_not_awaited()
        self.assertIn("Проверьте доступ", self.send.await_args.args[1])

    async def test_rejection(self):
        await self.a._notify_decision(self.call, self.app, False)
        self.bot.get_chat_member.assert_not_awaited()
        self.link.assert_not_awaited()
