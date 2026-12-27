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
        def sent(chat_id, text, **kwargs):
            if f"№{self.tid}<" not in text:
                raise RuntimeError("unrelated ticket in shared test database")
            return NS(message_id=mid)
        send = AsyncMock(side_effect=sent)
        with patch.object(self.bot, "send_message", send), patch.object(
                asyncio, "sleep", AsyncMock(side_effect=asyncio.CancelledError)):
            with self.assertRaises(asyncio.CancelledError):
                await self.app.reminder_worker()
        calls = [c for c in send.await_args_list if f"№{self.tid}<" in c.args[1]]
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
        await self.run_reminder(88101)
        await tickets.map_message(88102,99031,self.tid,player=True)
        data = (await self.run_reminder(88103))[-1][0].callback_data
        await tickets.map_message(88104,99031,self.tid,player=True)
        await self.run_reminder(88105)
        self.bot.reset_mock()
        message = AsyncMock()
        message.chat.id = self.app.ADMIN_CHAT_ID
        message.message_id = 88103
        message.reply_markup = self.app.helper_reminder_kb(self.tid,404,88102)
        call = NS(data=data, message=message, answer=AsyncMock(),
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
        call.message.edit_text.assert_not_awaited()
        edits = {c.kwargs["message_id"]: c.kwargs["reply_markup"]
                 for c in self.bot.edit_message_reply_markup.await_args_list}
        self.assertEqual(set(edits), {88101,88103,88105})
        self.assertIsNone(edits[88101])
        for mid in (88103,88105):
            buttons = [b for row in edits[mid].inline_keyboard for b in row]
            self.assertEqual([b.url for b in buttons], [f"https://t.me/c/123456/{mid-1}"])
        self.assertEqual(call.message.edit_reply_markup.await_args.kwargs["reply_markup"].inline_keyboard[0][0].url,
                         "https://t.me/c/123456/88102")
        self.assertEqual((await tickets.get_ticket_info(self.tid))[2],"closed")

    async def test_concurrent_close(self):
        db._fall_back()
        results = await asyncio.gather(*(tickets.close_assigned(self.tid,404,404) for _ in range(3)))
        self.assertEqual(sum(results),1)
        db.reconnect()
        self.assertEqual((await tickets.get_ticket_info(self.tid))[2],"closed")

    async def test_player_close_retry_offline(self):
        await self.run_reminder(88201)
        await self.run_reminder(88202)
        await self.run_reminder(88203)
        self.restart_offline()
        edit = self.bot.edit_message_reply_markup
        edit.side_effect = [RuntimeError(), self.app.TelegramBadRequest(method=None,message="message to edit not found"), None]
        self.bot.send_message.return_value = NS(message_id=88204)
        await self.app.user_close_ticket(self.tid, by_offer=False)
        self.assertEqual(edit.await_count, 3)
        self.restart_offline()
        edit.side_effect = None
        await self.app.clear_reminder_buttons()
        self.assertEqual(edit.await_count, 4)
        self.assertEqual(edit.await_args.kwargs["message_id"],88203)
        db.reconnect()
        self.assertFalse(db.offline())
        await self.app.clear_reminder_buttons()
        self.assertEqual(edit.await_count, 4)

    async def test_legacy_reminders_only_from_our_bot(self):
        a = self.app
        for mid in (88301,88302,88303):
            await tickets.map_message(mid,99031,self.tid)
        await tickets.close_ticket_db(self.tid)
        self.bot.id = 998
        url = "https://t.me/c/123456/88300"

        async def history(*args, **kwargs):
            for mid, sender, suffix in ((88301,998,"_reminder"),(88302,999,"_reminder"),(88303,998,"")):
                data = f"close_{self.tid}_404{suffix}".encode()
                yield NS(sender_id=sender, id=mid, reply_markup=NS(rows=[NS(buttons=[NS(data=data),NS(url=url)])]))

        with patch.object(a, "userbot", NS(iter_messages=history)):
            await a.index_legacy_reminders()
        edit = self.bot.edit_message_reply_markup
        edit.assert_awaited_once()
        self.assertEqual(edit.await_args.kwargs["message_id"],88301)
        self.assertEqual(edit.await_args.kwargs["reply_markup"].inline_keyboard[0][0].url,url)

    async def test_close_from_card_cleans_only_its_reminders(self):
        await self.run_reminder(88401)
        await self.run_reminder(88402)
        other = await tickets.create_ticket(99032)
        await tickets.activate_ticket(other, 404, 88403, "text")
        await tickets.map_message(88404, 99032, other, reminder_url="")
        call = NS(data=f"close_{self.tid}_404", message=NS(message_id=88001),
                  answer=AsyncMock(), from_user=NS(id=404,mention_html=lambda: "Helper"))
        await self.app.close_ticket_handler(call)
        await self.app.clear_reminder_buttons()
        edits = self.bot.edit_message_reply_markup.await_args_list
        self.assertEqual([c.kwargs["message_id"] for c in edits],[88402,88401])
        self.assertTrue(all(c.kwargs["reply_markup"] is None for c in edits))
