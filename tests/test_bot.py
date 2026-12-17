import asyncio
import logging
import os
import time
import unittest
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, patch

from aiohttp.test_utils import TestClient, TestServer

import antiraid
import health
import punish
from safe_logging import DiagnosticFormatter


class TestBot(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.bot = AsyncMock()
        for name, value in [("_bot", self.bot), ("_is_main_admin", AsyncMock(return_value=True)),
                            ("_cannot_punish", AsyncMock(return_value=False))]:
            self.enterContext(patch.object(punish, name, value))

    async def command(self, text):
        msg = NS(text=text, reply=AsyncMock(), chat=NS(id=10), from_user=NS(id=2),
                 reply_to_message=NS(from_user=NS(id=5, is_bot=False, full_name="Test")))
        await punish.punish_cmd(msg)
        return msg.reply.call_args.args[0]

    async def test_bad_durations(self):
        for duration in ("10с", "0мин", "2г", "367д"):
            for cmd in ("бан", "мут"):
                self.assertIn("Укажите срок", await self.command(cmd + " " + duration))
        self.bot.ban_chat_member.assert_not_called()
        self.bot.restrict_chat_member.assert_not_called()

    async def test_mute_forever(self):
        self.assertIn("навсегда", await self.command("мут навсегда"))
        self.assertIsNone(self.bot.restrict_chat_member.call_args.kwargs["until_date"])

    async def test_default_mute(self):
        await self.command("мут")
        until = self.bot.restrict_chat_member.call_args.kwargs["until_date"]
        self.assertAlmostEqual(until.timestamp() - time.time(), 604800, delta=5)

    async def test_ban(self):
        await self.command("бан 2ч")
        until = self.bot.ban_chat_member.call_args.kwargs["until_date"]
        self.assertAlmostEqual(until.timestamp() - time.time(), 7200, delta=5)
        await self.command("бан навсегда")
        self.assertNotIn("until_date", self.bot.ban_chat_member.call_args.kwargs)

    async def test_only_health(self):
        async with TestClient(TestServer(health.create_app())) as client:
            for route in ("/", "/admin", "/api/me", "/api/status", "/api/secrets", "/style.css"):
                self.assertEqual((await client.get(route)).status, 404)
            self.assertEqual((await client.post("/api/admin/pause")).status, 404)
            self.assertEqual(await (await client.get("/health")).text(), "ok")
            with patch.dict(health._health, bad_since=time.time()-200, reason="private"):
                response = await client.get("/health")
                self.assertEqual(response.status, 503)
                self.assertNotIn("private", await response.text())

    async def test_raid_restore(self):
        for row in ((10, True, 60), (10, False, 0), (10, None, None), None):
            with patch.object(antiraid, "_is_main_admin", AsyncMock(return_value=True)), \
                 patch.object(antiraid, "_pick_chat", AsyncMock(return_value=8)), \
                 patch.object(antiraid, "q", AsyncMock(return_value=row)), \
                 patch.object(antiraid, "_set_join_requests", AsyncMock(return_value="✅")) as join, \
                 patch.object(antiraid, "_set_slow", AsyncMock(return_value="✅")) as slow:
                await antiraid.cmd_stoprade(NS(from_user=NS(id=1), answer=AsyncMock()))
                if row and row[1] is not None:
                    join.assert_awaited_once_with(8, row[1])
                    slow.assert_awaited_once_with(8, row[2])
                else:
                    slow.assert_not_called()
                    join.assert_not_called()

    def test_log_omits_values(self):
        record = logging.LogRecord("bot", 40, "handler.py", 2, "@private %s", ("123456789",),
                                   (ValueError, ValueError("private@mail.test"), None))
        line = DiagnosticFormatter().format(record)
        self.assertIn("ValueError", line)
        self.assertNotIn("private", line)
        self.assertNotIn("123456789", line)


@unittest.skipUnless(os.getenv("TEST_DATABASE_URL"), "requires disposable TEST_DATABASE_URL")
class TestTickets(unittest.IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls):
        import database
        import tickets
        from psycopg2.pool import ThreadedConnectionPool
        cls.db, cls.t = database, tickets
        cls.pool = ThreadedConnectionPool(1, 10, dsn=os.environ["TEST_DATABASE_URL"])
        cls.addClassCleanup(cls.pool.closeall)
        cls.enterClassContext(patch.object(database, "db_pool", cls.pool))
        cls.enterClassContext(patch.object(database, "OWNER_ID", 0))
        database._init_db_sync()
        database._init_db_sync()

    async def asyncSetUp(self):
        self.id = await self.t.create_ticket(100, card_text="question")

    async def test_concurrent_claim(self):
        result = await asyncio.gather(*(self.t.activate_ticket(self.id, i, 77, "text") for i in range(1, 7)))
        self.assertEqual(sum(result), 1)
        self.assertEqual((await self.t.get_ticket_info(self.id))[1], result.index(True)+1)
        self.assertFalse(await self.t.reject_pending(self.id, 42))

    async def card_delivered(self):
        await self.db._db_exec("UPDATE tickets SET claim_retry_at=NULL WHERE ticket_id=%s", (self.id,))

    async def age(self):
        await self.db._db_exec("UPDATE tickets SET updated_at=now()-interval '25 hours' WHERE ticket_id=%s", (self.id,))

    async def test_idle_before_first_reply(self):
        await self.t.activate_ticket(self.id, 2, 77, "text")
        await self.card_delivered()
        await self.age()
        self.assertFalse(await self.t.expire_ticket(self.id, 2))

    async def test_stale_expiry(self):
        await self.t.activate_ticket(self.id, 2, 77, "text")
        await self.card_delivered()
        await self.t.touch_ticket(self.id, "admin")
        for actor in ("admin", "user"):
            await self.age()
            await self.t.touch_ticket(self.id, actor)
            self.assertFalse(await self.t.expire_ticket(self.id, 2))

    async def test_expire_once(self):
        await self.t.activate_ticket(self.id, 2, 77, "text")
        await self.card_delivered()
        await self.t.touch_ticket(self.id, "admin")
        await self.age()
        self.assertTrue(await self.t.expire_ticket(self.id, 2))
        self.assertFalse(await self.t.expire_ticket(self.id, 2))

    def claim_app(self):
        with patch.dict(os.environ, BOT_TOKEN="12345:test", USER_SESSION_STRING=""):
            import bot_app
        return bot_app

    async def test_expired_callback_still_updates(self):
        app = self.claim_app()
        call = NS(data=f"take_{self.id}", from_user=NS(id=7, mention_html=lambda: "@helper"),
                  message=NS(chat=NS(id=app.ADMIN_CHAT_ID), message_id=900),
                  answer=AsyncMock(side_effect=TimeoutError("callback expired")))
        bot = AsyncMock()
        with patch.object(app, "bot", bot), self.assertLogs(level="ERROR"):
            await app.take_ticket_handler(call)
        bot.edit_message_text.assert_awaited_once()
        opts = bot.edit_message_text.call_args.kwargs
        self.assertIn("В работе у:", opts["text"])
        self.assertIn("@helper", opts["text"])
        self.assertEqual(opts["message_id"], 900)
        self.assertEqual(opts["reply_markup"].inline_keyboard[0][0].callback_data, f"close_{self.id}_7")
        bot.send_message.assert_awaited_once()
        self.assertEqual(await self.db._db_one("SELECT last_actor, claim_retry_at FROM tickets WHERE ticket_id=%s",
                                                (self.id,)), ("user", None))

    async def test_card_retry_after_restart(self):
        app = self.claim_app()
        await self.t.activate_ticket(self.id, 7, 901, "photo")
        bot = AsyncMock()
        bot.edit_message_caption.side_effect = TimeoutError()
        with patch.object(app, "bot", bot), self.assertLogs(level="ERROR"):
            await app.sync_claim_card(self.id, "@helper")
        await self.t.touch_ticket(self.id, "admin")
        await self.age()
        self.assertFalse(await self.t.expire_ticket(self.id, 7))
        await self.db._db_exec("UPDATE tickets SET claim_retry_at=now(),card_text=repeat('x',1500) WHERE ticket_id=%s",
                               (self.id,))
        await asyncio.to_thread(self.db._init_db_sync)
        self.assertIn((self.id,), await self.t.due_claims())
        self.assertNotIn((self.id,), await self.t.due_claims())
        bot = AsyncMock()
        with patch.object(app, "bot", bot), patch.object(app, "_mention_html", AsyncMock(return_value="@helper")):
            await app.sync_claim_card(self.id)
            await app.sync_claim_card(self.id)
        bot.edit_message_caption.assert_awaited_once()
        caption = bot.edit_message_caption.call_args.kwargs["caption"]
        self.assertTrue(caption.startswith("🟢"))
        self.assertLessEqual(app.html_visible_len(caption), 1024)
        self.assertTrue(await self.t.expire_ticket(self.id, 7))

    async def test_deleted_card_is_replaced(self):
        app = self.claim_app()
        await self.t.activate_ticket(self.id, 7, 902, "text")
        bot = AsyncMock()
        bot.edit_message_text.side_effect = app.TelegramBadRequest(method=None, message="message to edit not found")
        bot.send_message.return_value = NS(message_id=903)
        with patch.object(app, "bot", bot):
            await app.sync_claim_card(self.id, "@helper")
            await app.sync_claim_card(self.id, "@helper")
        bot.send_message.assert_awaited_once()
        self.assertEqual(await self.t.get_user_by_group_msg(903), (100, self.id))
        self.assertEqual(await self.db._db_one("SELECT card_msg_id, claim_retry_at FROM tickets WHERE ticket_id=%s",
                                                (self.id,)), (903, None))

    async def test_legacy_claim_without_reply(self):
        await self.db._db_exec("DELETE FROM settings WHERE key='claim_recovery_v1'")
        await self.db._db_exec("UPDATE tickets SET status='active',admin_id=7,last_actor='admin' WHERE ticket_id=%s",
                               (self.id,))
        await self.age()
        await asyncio.to_thread(self.db._init_db_sync)
        self.assertEqual(await self.db._db_one(
            "SELECT last_actor, claim_retry_at IS NOT NULL FROM tickets WHERE ticket_id=%s", (self.id,)),
            ("user", True))
        await self.card_delivered()
        self.assertFalse(await self.t.expire_ticket(self.id, 7))

    async def test_delivery_recovery(self):
        with patch.dict(os.environ, BOT_TOKEN="12345:test", USER_SESSION_STRING=""):
            import bot_app
        bot = AsyncMock()
        bot.send_media_group.return_value = [NS(message_id=102), NS(message_id=103)]
        bot.send_message.side_effect = RuntimeError("offline")
        with patch.object(bot_app, "bot", bot), patch.object(bot_app, "get_user_notes", AsyncMock(return_value=[])):
            tid = await bot_app.dispatch_ticket_to_admin(4, NS(id=4, full_name="Test"), "question", "help", ["a","b"])
            self.assertEqual((await self.t.get_user_by_group_msg(102))[1], tid)
            self.assertIn("help", (await self.t.get_ticket_info(tid))[3])
            send = AsyncMock(return_value=NS(message_id=104))
            await self.t.retry_missing_cards(send)
            self.assertIn(tid, [call.args[0] for call in send.await_args_list])
            self.assertEqual((await self.t.get_user_by_group_msg(104))[1], tid)
            send.reset_mock()
            await self.t.retry_missing_cards(send)
            self.assertNotIn(tid, [call.args[0] for call in send.await_args_list])

    async def test_raid_schema(self):
        with patch.object(antiraid, "_get_db", self.db.get_db):
            await antiraid.init_tables()
            await antiraid.init_tables()
            await antiraid.q("SELECT previous_join, previous_slow FROM raid_events")
