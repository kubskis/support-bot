"""Use only a disposable PostgreSQL database."""
import asyncio
import os
import tempfile
import unittest
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, patch

import psycopg2
import database as db
import tickets


@unittest.skipUnless(os.getenv("TEST_DATABASE_URL"), "requires disposable TEST_DATABASE_URL")
class TestReserve(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        directory = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(patch.dict(os.environ, DATA_DIR=directory, BOT_TOKEN="12345:test",
                                     USER_SESSION_STRING="", ADMIN_CHAT_ID="-900"))
        self.enterContext(patch.multiple(db, DATABASE_URL=os.environ["TEST_DATABASE_URL"],
                                         db_pool=None, _store=None, _conflict=False, OWNER_ID=0))
        import bot_app
        self.app = bot_app
        db.initialize()
        self.addCleanup(self.shutdown)

    def shutdown(self):
        if db.db_pool and not db.db_pool.closed:
            db.db_pool.closeall()
        db._store.db.close()

    def restart_offline(self):
        self.shutdown()
        with patch.object(db, "_make_db_pool", side_effect=psycopg2.OperationalError()):
            db.initialize()
        self.assertTrue(db.offline())

    def rejection(self, tid):
        a = self.app
        self.enterContext(patch.multiple(a, bot=AsyncMock(), main_keyboard=AsyncMock(return_value=None)))
        return NS(data=f"reject_{tid}", answer=AsyncMock(),
                  from_user=NS(id=405, mention_html=lambda: "Агент"),
                  message=NS(chat=NS(id=a.ADMIN_CHAT_ID), message_id=417, photo=None, video=None))

    async def test_instant_rejection_only_once(self):
        a = self.app
        tid = await tickets.create_ticket(99001, card_text="Вопрос")
        call = self.rejection(tid)
        await asyncio.gather(a.reject_ticket_handler(call), a.reject_ticket_handler(call))
        self.assertEqual((await tickets.get_ticket_info(tid))[1:3], (405, "rejected"))
        a.bot.send_message.assert_awaited_once()
        uid, text = a.bot.send_message.await_args.args
        self.assertEqual(uid, 99001)
        self.assertIn(f"№{tid}", text)
        self.assertIn("не раскрываем", text)
        card = a.bot.edit_message_text.await_args.kwargs
        self.assertIn("отклонён", card["text"])
        self.assertIsNone(card["reply_markup"])
        self.assertFalse(await db._db_one("SELECT 1 FROM pending_rejections WHERE ticket_id=%s", (tid,)))

    async def test_offline_rejection_expired_button_and_blocked_user(self):
        a = self.app
        tid = await tickets.create_ticket(99002, card_text="Х"*1200)
        call = self.rejection(tid)
        await db._db_exec("UPDATE tickets SET card_msg_id=417,card_kind='photo' WHERE ticket_id=%s", (tid,))
        db._fall_back()
        call.answer.side_effect = RuntimeError("expired")
        a.bot.send_message.side_effect = a.TelegramForbiddenError(method=None, message="blocked")
        await a.reject_ticket_handler(call)
        card = a.bot.edit_message_caption.await_args.kwargs
        self.assertIn("отклонён", card["caption"])
        self.assertIn("Не удалось отправить", card["caption"])
        self.assertIsNone(card["reply_markup"])
        db.reconnect()
        self.assertFalse(db.offline())
        self.assertEqual((await tickets.get_ticket_info(tid))[2], "rejected")

    async def test_retire_drafts_after_offline_upgrade(self):
        await db._db_exec("CREATE TABLE recruit_drafts (payload TEXT)")
        with db._store.db as local:
            local.execute("CREATE TABLE recruit_drafts (payload TEXT)")
            local.execute("INSERT INTO dirty VALUES ('recruit_drafts','[1]',NULL)")
            local.execute("""UPDATE meta SET value=json_set(value,'$.recruit_drafts',json('{}'))
                             WHERE name='schema'""")
        self.restart_offline()
        self.assertNotIn("recruit_drafts", db._store.schema)
        self.assertIsNone(db._store.db.execute("SELECT 1 FROM dirty WHERE tbl='recruit_drafts'").fetchone())
        db.reconnect()
        self.assertFalse(db.offline())
        self.assertEqual(await db._db_one("SELECT to_regclass('recruit_drafts')"), (None,))

    async def test_disconnect_restart_and_return(self):
        tid = await tickets.create_ticket(721, card_text="before")
        await tickets.map_message(4881, 721, tid)
        await db._db_exec("INSERT INTO banned_users VALUES (%s,%s) ON CONFLICT DO NOTHING", (9977, "test"))
        await db._db_exec("INSERT INTO recruiters VALUES (%s) ON CONFLICT DO NOTHING", (9877,))
        # Terminate only this test's own idle connection.
        conn = db.db_pool.getconn()
        pid = conn.get_backend_pid()
        db.db_pool.putconn(conn)
        other = psycopg2.connect(db.DATABASE_URL)
        self.addCleanup(other.close)
        with other, other.cursor() as pg:
            pg.execute("SELECT pg_terminate_backend(%s, 2000)", (pid,))
        self.assertEqual(await tickets.get_user_by_group_msg(4881), (721, tid))
        self.assertTrue(db.offline())
        self.assertEqual(await db._db_one("SELECT reason FROM banned_users WHERE user_id=9977"), ("test",))
        self.assertEqual(await db._db_one("SELECT user_id FROM recruiters WHERE user_id=9877"), (9877,))
        claims = await asyncio.gather(*(tickets.activate_ticket(tid, i, 4881, "text") for i in range(5, 11)))
        self.assertEqual(sum(claims), 1)
        await db._db_exec("UPDATE tickets SET claim_retry_at=now()-interval '2 minutes' WHERE ticket_id=%s", (tid,))
        self.assertIn((tid,), await tickets.due_claims())
        await tickets.tlog(tid, "user", 721, "offline text")
        await tickets.touch_ticket(tid, "admin")
        self.assertFalse(await tickets.expire_ticket(tid, claims.index(True)+5))
        new = await tickets.create_ticket(722, render=lambda n: f"ticket {n}")
        await tickets.map_message(4882, 722, new)
        self.restart_offline()
        self.assertEqual(await tickets.get_user_by_group_msg(4882), (722, new))
        self.assertEqual((await tickets.get_ticket_info(new))[3], f"ticket {new}")
        await tickets.close_ticket_db(tid)
        # Simulate process death between the two database commits.
        with other, other.cursor() as pg:
            db._store.flush(pg)
        db.reconnect()
        self.assertFalse(db.offline())
        self.assertTrue(db.paused())
        self.assertEqual((await tickets.get_ticket_info(tid))[2], "closed")
        self.assertEqual(await db._db_one("SELECT COUNT(*) FROM ticket_messages WHERE ticket_id=%s AND sender='user'", (tid,)), (1,))
        self.assertGreater(await tickets.create_ticket(723), new)

    async def test_forms_and_replies(self):
        a = self.app
        uid, mid = 8047, 987654
        await a.set_setting("recruit_form_example", "cached")
        db._fall_back()
        self.assertEqual(await db._db_one("SELECT value FROM settings WHERE key=%s", ("recruit_form_example",)), ("cached",))
        await a.app_pending_set(uid, "operator")
        await a.app_pending_set(uid, "operator")
        self.assertTrue(await a.app_pending_exists(uid, "operator"))
        await a.app_msg_add(mid, mid, uid, "operator", "card")
        await db._db_exec("INSERT INTO app_history(user_id,kind,msg_id,round) VALUES (%s,%s,%s,1)", (uid,"operator",mid))
        self.restart_offline()
        self.assertEqual(await a.app_msg_get(mid), (mid, uid, "operator", "card"))
        await a.app_msg_add(mid+1, mid, uid, "operator", "reply")
        await db._db_exec("UPDATE app_history SET decided=TRUE,result='ok' WHERE msg_id=%s", (mid,))
        await a.app_pending_clear(uid, "operator")
        db.reconnect()
        self.assertFalse(db.offline())
        self.assertFalse(await a.app_pending_exists(uid, "operator"))
        self.assertEqual(await a.app_msg_get(mid+1), (mid, uid, "operator", "reply"))
        self.assertEqual(await db._db_one("SELECT decided,result FROM app_history WHERE msg_id=%s", (mid,)), (True, "ok"))

    async def test_conflict_does_not_overwrite(self):
        tid = await tickets.create_ticket(735)
        db._fall_back()
        await tickets.activate_ticket(tid, 22, 122, "text")
        other = psycopg2.connect(db.DATABASE_URL)
        self.addCleanup(other.close)
        with other, other.cursor() as pg:
            pg.execute("UPDATE tickets SET status='closed' WHERE ticket_id=%s", (tid,))
        db.reconnect()
        self.assertEqual(db.mode(), "conflict")
        self.assertEqual((await tickets.get_ticket_info(tid))[2], "active")
        with other, other.cursor() as pg:
            pg.execute("SELECT status FROM tickets WHERE ticket_id=%s", (tid,))
            self.assertEqual(pg.fetchone(), ("closed",))

    async def test_two_outages_and_restart(self):
        db._fall_back()
        tid = await tickets.create_ticket(9012, card_text="recover")
        await self.app.app_pending_set(9012, "actor")
        db.reconnect()
        self.assertFalse(db.offline())
        db._fall_back()
        self.assertTrue(await tickets.activate_ticket(tid, 45, 120011, "text"))
        await self.app.app_pending_clear(9012, "actor")
        db.reconnect()
        self.assertFalse(db.offline())
        self.shutdown()
        db.initialize()
        self.assertTrue(db.paused())
        self.assertFalse(await self.app.app_pending_exists(9012, "actor"))
        self.assertEqual((await tickets.get_ticket_info(tid))[1], 45)

    async def test_lost_commit_confirmation(self):
        with db.get_db() as tx:
            tx.execute("INSERT INTO tickets(user_id) VALUES (%s) RETURNING ticket_id", (7010,))
            tid = tx.fetchone()[0]
            tx.conn.commit()
            tx.conn.close()
        self.assertTrue(db.offline())
        self.assertEqual((await tickets.get_ticket_info(tid))[0], 7010)
        db.reconnect()
        self.assertFalse(db.offline())
        self.assertEqual(await db._db_one("SELECT count(*) FROM tickets WHERE user_id=7010"), (1,))

    async def test_offline_editor_submission(self):
        import test_questions
        db._fall_back()
        await test_questions.editor_and_candidate(self)
        db.reconnect()
        self.assertFalse(db.offline())
        self.assertTrue(await self.app.app_pending_exists(11, "creative"))

    async def add_application(self, uid, kind, mid, rnd=812):
        row = await db._db_one("""INSERT INTO app_history(user_id,kind,msg_id,round,full_name)
            VALUES (%s,%s,%s,%s,'A & B') RETURNING id""", (uid, kind, mid, rnd))
        return await self.app.rq.find(row[0])

    async def test_queue_counts_and_archive_offline(self):
        from unittest.mock import AsyncMock
        a = self.app
        self.enterContext(patch.object(a, "recruit_round", AsyncMock(return_value=812)))
        await a.app_pending_set(701, "secret")
        actor = await self.add_application(702, "actor", None)
        hosts = [await self.add_application(703+i, "host", 800+i) for i in range(3)]
        await self.add_application(709, "actor", 810, 811)
        db._fall_back()
        text, kb = await a._queue_page(0, 0)
        self.assertIn("ждут решения: 4", text)
        self.assertNotIn("secret", text)
        self.assertIn("Ждут решения: <b>3", await a.recruit_summary("host"))
        self.assertIn("Ждут решения: <b>1", await a.recruit_summary("actor"))
        self.assertEqual(sum(b.callback_data.startswith("rq:view:") for r in kb.inline_keyboard for b in r), 4)
        self.assertTrue(await a.rq.decide(actor, "archived"))
        self.assertFalse(await a.rq.decide(actor, "ok"))
        self.assertTrue(await a.rq.decide(hosts[0], "no"))
        db.reconnect()
        self.assertFalse(db.offline())
        self.assertIn("ждут решения: 2", (await a._queue_page(0, 0))[0])
        self.assertIn("Закрыто без уведомления: <b>1", await a.recruit_summary("actor"))

    async def test_old_card_and_concurrent_decisions(self):
        a = self.app
        old = await self.add_application(8712, "actor", 987621, 814)
        await a.app_pending_set(8712, "actor")
        new = await self.add_application(8712, "actor", 987622, 814)
        self.assertTrue(await a.rq.decide(old, "archived"))
        self.assertTrue(await a.app_pending_exists(8712, "actor"))
        results = await asyncio.gather(a.rq.decide(new, "ok"), a.rq.decide(new, "no"))
        self.assertEqual(sum(results), 1)
        self.assertFalse(await a.app_pending_exists(8712, "actor"))

    async def test_deleted_card_and_permissions(self):
        from types import SimpleNamespace as NS
        from unittest.mock import AsyncMock
        a = self.app
        app = await self.add_application(8813, "host", 99876, 815)
        user = NS(id=21, full_name="Admin", username="staff")
        message = NS(chat=NS(id=a.ADMIN_CHAT_ID), message_id=22, edit_text=AsyncMock())
        call = NS(message=message, from_user=user, answer=AsyncMock(), data=f"rq:do_no:{app.id}:0:0")
        can = self.enterContext(patch.object(a, "can_decide_application", AsyncMock(return_value=False)))
        send = self.enterContext(patch.object(a, "_send_retry", AsyncMock()))
        bot = self.enterContext(patch.object(a, "bot", AsyncMock()))
        bot.edit_message_reply_markup.side_effect = RuntimeError("deleted")
        await a.queue_action(call)
        send.assert_not_awaited()
        self.assertIsNotNone(await a.rq.find(app.id))
        can.return_value = True
        call.data = f"rq:no:{app.id}:0:0"
        await a.queue_action(call)
        send.assert_not_awaited()
        call.data = f"rq:do_no:{app.id}:0:0"
        await a.queue_action(call)
        await a.queue_action(call)
        self.assertEqual(sum(c.args[0] == app.uid for c in send.await_args_list), 1)
        self.assertIsNone(await a.rq.find(app.id))

    async def test_queue_pages_and_accept(self):
        from types import SimpleNamespace as NS
        from unittest.mock import AsyncMock
        a = self.app
        self.enterContext(patch.object(a, "recruit_round", AsyncMock(return_value=845)))
        self.enterContext(patch.object(a, "can_decide_application", AsyncMock(return_value=True)))
        self.enterContext(patch.object(a, "bot", AsyncMock()))
        send = self.enterContext(patch.object(a, "_send_retry", AsyncMock()))
        self.enterContext(patch.object(a, "team_chat_id", return_value=-100123))
        self.enterContext(patch.object(a, "_team_status", AsyncMock(return_value="left")))
        link = self.enterContext(patch.object(a, "_make_team_link", AsyncMock(return_value=("test", ""))))
        for i in range(9):
            app = await self.add_application(9100+i, "operator", 53001+i, 845)
        _, kb = await a._queue_page(0, 1)
        self.assertEqual(kb.inline_keyboard[0][0].callback_data, f"rq:view:{app.id}:0:1")
        user = NS(id=21, full_name="Admin", username=None)
        message = NS(chat=NS(id=a.ADMIN_CHAT_ID), message_id=77, edit_text=AsyncMock())
        call = NS(message=message, from_user=user, answer=AsyncMock(), data=f"rq:do_ok:{app.id}:0:1")
        await a.queue_action(call)
        message.message_id = app.mid
        call.data = f"recdec_no_operator_{app.uid}"
        await a.recruit_decision(call)
        link.assert_awaited_once_with("operator", app.uid)
        self.assertEqual(sum(c.args[0] == app.uid for c in send.await_args_list), 1)
        self.assertIn("ждут решения: 8", (await a._queue_page(0, 1))[0])
