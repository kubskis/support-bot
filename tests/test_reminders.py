import asyncio
import os
import unittest
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, patch

import database as db
import tickets
import test_reserve
from test_questions import context, msg


@unittest.skipUnless(os.getenv("TEST_DATABASE_URL"), "requires disposable TEST_DATABASE_URL")
class HelperReminders(unittest.IsolatedAsyncioTestCase):
    shutdown = test_reserve.TestReserve.shutdown
    restart_offline = test_reserve.TestReserve.restart_offline

    def setUp(self):
        test_reserve.TestReserve.setUp(self)
        self.bot = AsyncMock()
        self.bot.get_chat.return_value = NS(full_name="Helper")
        self.enterContext(patch.multiple(self.app, bot=self.bot, ADMIN_CHAT_ID=-100123456,
            is_quiet_hours=lambda: False, is_main_admin=AsyncMock(return_value=False),
            is_support_member=AsyncMock(return_value=True), register_user=AsyncMock(),
            is_banned=AsyncMock(return_value=False)))

    async def asyncSetUp(self):
        self.tid = await tickets.create_ticket(99031, card_text="Вопрос игрока")
        await tickets.map_message(88001, 99031, self.tid)
        await tickets.activate_ticket(self.tid, 404, 88001, "photo")
        await db._db_exec("UPDATE tickets SET claim_retry_at=NULL WHERE ticket_id=%s", (self.tid,))

    async def run_reminder(self, mid):
        await db._db_exec("""UPDATE tickets SET updated_at=now()-interval '25 minutes',
            last_idle_remind=now()-interval '65 minutes' WHERE ticket_id=%s""", (self.tid,))
        self.bot.send_message.return_value = NS(message_id=mid)
        with patch.object(asyncio, "sleep", AsyncMock(side_effect=asyncio.CancelledError)):
            with self.assertRaises(asyncio.CancelledError):
                await self.app.reminder_worker()
        calls = [c for c in self.bot.send_message.await_args_list if f"№{self.tid}<" in c.args[1]]
        self.assertIn("https://t.me/c/123456/88001", calls[-1].args[1])
        return calls[-1].kwargs["reply_markup"].inline_keyboard

    async def test_latest_player_message_survives_repeat_and_restart(self):
        self.assertEqual(len(await self.run_reminder(88002)), 1)
        db._fall_back()
        m = msg("Ответ")
        m.from_user.id = 99031
        with patch.object(self.app,"relay_message",AsyncMock(return_value=[88003,88004])):
            await self.app.user_private_message(m,context())
        await tickets.map_message(88005, 99031, self.tid)
        self.restart_offline()
        db.reconnect()
        self.assertFalse(db.offline())
        for mid in (88006,88007):
            rows = await self.run_reminder(mid)
            self.assertEqual(rows[0][0].url, "https://t.me/c/123456/88004")
            self.assertEqual(rows[1][0].callback_data, f"close_{self.tid}_404_reminder")

    async def test_close_from_reminder_only_once(self):
        data = self.app.helper_reminder_kb(self.tid,404,None).inline_keyboard[-1][0].callback_data
        call = NS(data=data, message=AsyncMock(), answer=AsyncMock(),
                  from_user=NS(id=405,mention_html=lambda: "Helper"))
        await self.app.close_ticket_handler(call)
        self.assertEqual((await tickets.get_ticket_info(self.tid))[2],"active")
        call.from_user.id = 404
        call.answer.side_effect = RuntimeError("expired")
        await self.app.close_ticket_handler(call)
        call.answer.side_effect = None
        await self.app.close_ticket_handler(call)
        self.bot.send_message.assert_awaited_once()
        self.assertEqual(self.bot.send_message.await_args.args[0],99031)
        card = self.bot.edit_message_caption.await_args.kwargs
        self.assertEqual(card["message_id"],88001)
        self.assertIn("закрыта",card["caption"])
        call.message.edit_text.assert_awaited_once()
        self.assertEqual((await tickets.get_ticket_info(self.tid))[2],"closed")

    async def test_concurrent_close(self):
        db._fall_back()
        results = await asyncio.gather(*(tickets.close_assigned(self.tid,404,404) for _ in range(3)))
        self.assertEqual(sum(results),1)
        db.reconnect()
        self.assertEqual((await tickets.get_ticket_info(self.tid))[2],"closed")
