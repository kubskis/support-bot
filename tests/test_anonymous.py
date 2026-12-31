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
        self.enterContext(patch.multiple(self.app, bot=self.bot, is_banned=AsyncMock(return_value=False),
            is_main_admin=AsyncMock(return_value=True), register_user=AsyncMock(), creation_lock=asyncio.Lock(),
            get_user_notes=AsyncMock(return_value=[(1,"private note","owner")])))
        self.state = context()
        self.user = NS(id=512398765, username="admin_private", full_name="Admin Name")
        self.call = NS(from_user=self.user, message=msg(), answer=AsyncMock())

    async def asyncSetUp(self):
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
        await asyncio.gather(
            a.process_question(self.message(2,video="vid",album="A"),self.state),
            a.process_question(self.message(1,photo="pic",caption="Куда <идти>?",album="A"),self.state))
        self.bot.send_media_group.assert_awaited_once()
        media = self.bot.send_media_group.await_args.kwargs["media"]
        self.assertEqual([x.media for x in media], ["pic","vid"])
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
        self.bot.send_message.return_value = NS(message_id=93005)
        await a.user_private_message(self.message(3,"Дополнение"),self.state)
        self.assert_private(self.bot.send_message.await_args.args[1])
        reply = msg("Помогу",message_id=93006,reply_to_message=NS(message_id=93005),content_type="text")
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
        for i in range(6):
            await a.process_question(self.message(i,photo=str(i)),self.state)
        self.assertIsNone(await self.state.get_state())
        await a.start_anonymous_question(self.call,self.state)
        a.is_main_admin.return_value = False
        await a.process_question(self.message(7,"Вопрос"),self.state)
        self.assertIsNone(await tickets.get_active_ticket(self.user.id))
