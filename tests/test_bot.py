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
        result = await asyncio.gather(*(self.t.activate_ticket(self.id, i) for i in range(1, 7)))
        self.assertEqual(sum(result), 1)
        self.assertEqual((await self.t.get_ticket_info(self.id))[1], result.index(True)+1)
        self.assertFalse(await self.t.reject_pending(self.id, 42))

    async def age(self):
        await self.db._db_exec("UPDATE tickets SET updated_at=now()-interval '25 hours' WHERE ticket_id=%s", (self.id,))

    async def test_idle_before_first_reply(self):
        await self.t.activate_ticket(self.id, 2)
        await self.age()
        self.assertFalse(await self.t.expire_ticket(self.id, 2))

    async def test_stale_expiry(self):
        await self.t.activate_ticket(self.id, 2)
        await self.t.touch_ticket(self.id, "admin")
        for actor in ("admin", "user"):
            await self.age()
            await self.t.touch_ticket(self.id, actor)
            self.assertFalse(await self.t.expire_ticket(self.id, 2))

    async def test_expire_once(self):
        await self.t.activate_ticket(self.id, 2)
        await self.t.touch_ticket(self.id, "admin")
        await self.age()
        self.assertTrue(await self.t.expire_ticket(self.id, 2))
        self.assertFalse(await self.t.expire_ticket(self.id, 2))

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
