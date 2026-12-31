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
class AnonymousQuestion(unittest.IsolatedAsyncioTestCase):
    shutdown = test_reserve.TestReserve.shutdown
    restart_offline = test_reserve.TestReserve.restart_offline

    def setUp(self):
        test_reserve.TestReserve.setUp(self)
        self.bot = AsyncMock()
        self.bot.send_message.return_value = NS(message_id=93001)
        self.bot.send_video.return_value = NS(message_id=93002)
        self.bot.send_media_group.return_value = [NS(message_id=93003),NS(message_id=93004)]
        self.enterContext(patch.multiple(self.app, bot=self.bot, _SETTINGS={}, _SETTINGS_AT=0, is_banned=AsyncMock(return_value=False),
            is_main_admin=AsyncMock(return_value=True), register_user=AsyncMock(), creation_lock=asyncio.Lock(),
            get_user_notes=AsyncMock(return_value=[(1,"private note","owner")])))
        self.state = context()
        self.user = NS(id=512398765, username="admin_private", full_name="Admin Name")
        self.call = NS(from_user=self.user, message=msg(), answer=AsyncMock())

    async def asyncSetUp(self):
        await db._db_exec("DELETE FROM settings WHERE key='anonymous_questions'")
        await db._db_exec("UPDATE users SET anon_question_until=NULL WHERE user_id=%s",(self.user.id,))
        await db._db_exec("UPDATE tickets SET status='closed' WHERE user_id=%s",(self.user.id,))

    def message(self, mid, text=None, photo=None, video=None, caption=None, album=None):
        m = msg(text, message_id=mid, photo=[NS(file_id=photo)] if photo else None,
                video=NS(file_id=video) if video else None,caption=caption,content_type="text")
        m.from_user, m.media_group_id = self.user, album
        return m

    def assert_private(self, text):
        self.assertIn("Анонимно",text)
        for marker in (str(self.user.id),self.user.full_name,self.user.username,"tg://user","private note","тест"):
            self.assertNotIn(marker.lower(),text.lower())

    async def test_mixed_album_and_anonymous_conversation(self):
        a = self.app
        await a.start_anonymous_question(self.call,self.state)
        self.bot.send_media_group.return_value = [NS(message_id=93003+i) for i in range(10)]
        await asyncio.gather(
            *(a.process_question(self.message(i,video=str(i),album="A"),self.state)
              for i in range(10,2,-1)),
            a.process_question(self.message(2,video="vid",album="A"),self.state),
            a.process_question(self.message(1,photo="pic",caption="Куда <идти>?",album="A"),self.state))
        self.bot.send_media_group.assert_awaited_once()
        media = self.bot.send_media_group.await_args.kwargs["media"]
        self.assertEqual([x.media for x in media], ["pic","vid"] + list(map(str, range(3,11))))
        self.assert_private(media[0].caption)
        self.assertIn("Куда &lt;идти&gt;?",media[0].caption)
        self.assertIn("#Вопрос",media[0].caption)
        a.get_user_notes.assert_not_awaited()
        tid = (await tickets.get_active_ticket(self.user.id))[0]
        self.assert_private((await tickets.get_ticket_info(tid))[3])
        self.assertEqual(await tickets.get_user_by_group_msg(93004),(self.user.id,tid))
        for mid in (93001,93003,93004,93999):
            reply = NS(message_id=mid,text=f"Заявка №{tid}",caption=None)
            self.assertEqual(await a._moderation_target(reply),(None,None))
        self.restart_offline()
        await tickets.activate_ticket(tid,512,93001,"ctrl")
        self.bot.send_message.return_value = NS(message_id=93015)
        await a.user_private_message(self.message(3,"Дополнение"),self.state)
        self.assert_private(self.bot.send_message.await_args.args[1])
        reply = msg("Помогу",message_id=93016,reply_to_message=NS(message_id=93015),content_type="text")
        reply.from_user.id = 512
        reply.react = AsyncMock()
        await a.handle_admin_group_messages(reply)
        self.assertEqual(self.bot.send_message.await_args.args[0],self.user.id)
        self.assertIn("Помогу",self.bot.send_message.await_args.args[1])
        db.reconnect()
        self.assertFalse(db.offline())
        self.assertTrue((await tickets.get_active_ticket(self.user.id))[3])

    async def test_video_before_text_and_reminder(self):
        a = self.app
        await a.start_anonymous_question(self.call,self.state)
        await a.process_question(self.message(1,video="v"), self.state)
        self.bot.send_video.assert_not_awaited()
        await a.process_question(self.message(2,"Вопрос"),self.state)
        self.assert_private(self.bot.send_video.await_args.kwargs["caption"])
        tid = (await tickets.get_active_ticket(self.user.id))[0]
        await db._db_exec("UPDATE tickets SET last_unassigned_remind=now()-interval '3 hours' WHERE ticket_id=%s",(tid,))
        with patch.object(a,"is_quiet_hours",return_value=False), patch.object(
                asyncio,"sleep",AsyncMock(side_effect=asyncio.CancelledError)):
            with self.assertRaises(asyncio.CancelledError):
                await a.reminder_worker()
        reminders = [c.args[1] for c in self.bot.send_message.await_args_list
                     if f"№{tid}<" in c.args[1] and "Необработанная" in c.args[1]]
        self.assertEqual(len(reminders),1)
        self.assert_private(reminders[0])

    async def test_normal_video_not_anonymous(self):
        a = self.app
        m = self.message(1,video="video",caption="Обычный вопрос")
        await a.start_question(m,self.state)
        await a.process_question(m,self.state)
        caption = self.bot.send_video.await_args.kwargs["caption"]
        for marker in (str(self.user.id),self.user.full_name,self.user.username,"private note"):
            self.assertIn(marker,caption)
        self.assertNotIn("Анонимно",caption)

    async def test_access_and_limit(self):
        a = self.app
        a.is_main_admin.return_value = False
        await a.start_anonymous_question(self.call,self.state)
        self.assertIsNone(await self.state.get_state())
        a.is_main_admin.return_value = True
        await a.start_anonymous_question(self.call,self.state)
        for i in range(11):
            await a.process_question(self.message(i,photo=str(i)),self.state)
        self.assertIsNone(await self.state.get_state())
        await a.start_anonymous_question(self.call,self.state)
        a.is_main_admin.return_value = False
        await a.process_question(self.message(7,"Вопрос"),self.state)
        self.assertIsNone(await tickets.get_active_ticket(self.user.id))

    async def toggle(self):
        await self.app.toggle_anonymous_questions(self.call)

    async def choose(self, action, session=None):
        session = session or (await self.state.get_data())["question_session"]
        cb = NS(from_user=self.user, message=self.call.message, answer=AsyncMock(),
                data=f"qsend:{action}:{session}")
        await self.app.choose_question_delivery(cb,self.state)
        return cb

    async def test_cooldown_after_close_and_restart(self):
        a = self.app
        await self.toggle()
        with patch.object(a, "time", wraps=a.time) as clock:
            clock.time.return_value = 2000000000
            m = self.message(1,text="Первый вопрос")
            await a.start_question(m,self.state)
            await a.process_question(m,self.state)
            self.assertIn("10 минут", m.answer.await_args.args[0])
            await self.choose("anon")
            self.assertEqual(await a.anonymous_wait_seconds(self.user.id),600)
            self.assertEqual(await a.anonymous_wait_seconds(self.user.id+1),0)
            await db._db_exec("UPDATE tickets SET status='closed' WHERE user_id=%s",(self.user.id,))
            self.restart_offline()
            self.bot.send_message.reset_mock()
            self.bot.send_message.return_value = NS(message_id=95199)
            m = self.message(2,text="Второй вопрос")
            await a.start_question(m,self.state)
            await a.process_question(m,self.state)
            clock.time.return_value += 599
            cb = await self.choose("anon")
            self.assertIn("01 сек", cb.answer.await_args.args[0])
            self.bot.send_message.assert_not_awaited()
            self.assertEqual((await self.state.get_data())["q_text"],"Второй вопрос")
            clock.time.return_value += 1
            await self.choose("anon")
            self.assert_private(self.bot.send_message.await_args.args[1])
            self.assertEqual(await a.anonymous_wait_seconds(self.user.id),600)

    async def test_named_during_cooldown(self):
        a = self.app
        await self.toggle()
        await db._db_exec("INSERT INTO users (user_id,anon_question_until) VALUES (%s,4102444800) "
                          "ON CONFLICT (user_id) DO UPDATE SET anon_question_until=excluded.anon_question_until",
                          (self.user.id,))
        m = self.message(1,text="Вопрос с именем")
        await a.start_question(m,self.state)
        await a.process_question(m,self.state)
        await self.choose("anon")
        self.bot.send_message.assert_not_awaited()
        await self.choose("named")
        self.assertIn(self.user.username, self.bot.send_message.await_args.args[1])

    async def test_optional_private_with_media_and_duplicate_click(self):
        a = self.app
        await self.toggle()
        a.is_main_admin.return_value = False
        m = self.message(1,video="v",caption="Мой вопрос")
        await a.start_question(m,self.state)
        await a.process_question(m,self.state)
        self.bot.send_video.assert_not_awaited()
        self.assertIn("без ответа", m.answer.await_args.args[0])
        buttons = m.answer.await_args.kwargs["reply_markup"].inline_keyboard
        self.assertEqual(len(buttons),3)
        self.assertIn("анонимно",buttons[1][0].text)
        session = (await self.state.get_data())["question_session"]
        await asyncio.gather(self.choose("anon",session),self.choose("named",session))
        self.bot.send_video.assert_awaited_once()
        self.assert_private(self.bot.send_video.await_args.kwargs["caption"])
        self.assertTrue((await tickets.get_active_ticket(self.user.id))[3])
        self.assertIsNone(await self.state.get_state())

    async def test_toggle_permissions_and_switch_off_at_confirmation(self):
        a = self.app
        a.is_main_admin.return_value = False
        await self.toggle()
        self.assertFalse(await a.anonymous_questions_enabled())
        a.is_main_admin.return_value = True
        await self.toggle()
        m = self.message(1,text="Мой вопрос")
        await a.start_question(m,self.state)
        await a.process_question(m,self.state)
        await self.toggle()
        await self.choose("anon")
        self.bot.send_message.assert_not_awaited()
        self.assertIsNone(await tickets.get_active_ticket(self.user.id))
        self.assertIn("не отправлен", self.call.message.edit_text.await_args.args[0])
        await self.choose("named")
        self.assertIn(self.user.username, self.bot.send_message.await_args.args[1])
        self.assertFalse((await tickets.get_active_ticket(self.user.id))[3])

    async def test_cancel_stale_and_switch_off_during_input(self):
        a = self.app
        await self.toggle()
        m = self.message(1,text="Первый вопрос")
        await a.start_question(m,self.state)
        await a.process_question(m,self.state)
        session = (await self.state.get_data())["question_session"]
        await self.choose("cancel")
        self.assertEqual(await self.state.get_data(),{})
        m = self.message(2,text="Второй вопрос")
        await a.start_question(m,self.state)
        await self.toggle()
        await a.process_question(m,self.state)
        self.assertEqual(await self.state.get_state(),a.Form.question_delivery.state)
        await self.choose("named",session)
        self.bot.send_message.assert_not_awaited()
        await self.choose("cancel")
        self.assertIsNone(await tickets.get_active_ticket(self.user.id))

    async def test_toggle_offline_and_admin_test_independent(self):
        self.bot.send_message.return_value = NS(message_id=94117)
        a = self.app
        db._fall_back()
        await self.toggle()
        self.restart_offline()
        a._SETTINGS.clear()
        a._SETTINGS_AT = 0
        self.assertTrue(await a.anonymous_questions_enabled())
        await a.start_anonymous_question(self.call,self.state)
        await a.process_question(self.message(4,"Вопрос"),self.state)
        self.assert_private(self.bot.send_message.await_args.args[1])
        db.reconnect()
        self.assertFalse(db.offline())
        self.assertEqual(await db._db_one("SELECT value FROM settings WHERE key='anonymous_questions'"),("true",))
