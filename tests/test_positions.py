import os
import unittest
from copy import deepcopy
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, patch

import database as db
import drafts
import positions as pos
import test_reserve
from test_questions import context, msg, step


@unittest.skipUnless(os.getenv("TEST_DATABASE_URL"), "requires disposable TEST_DATABASE_URL")
class Positions(unittest.IsolatedAsyncioTestCase):
    shutdown = test_reserve.TestReserve.shutdown
    restart_offline = test_reserve.TestReserve.restart_offline

    def setUp(self):
        test_reserve.TestReserve.setUp(self)
        a = self.app
        self.enterContext(patch.multiple(a, RECRUIT_KINDS=deepcopy(a.RECRUIT_KINDS),
                         RECRUIT_FORMS=deepcopy(a.RECRUIT_FORMS), _SETTINGS={}, _SETTINGS_AT=0,
                         bot=AsyncMock(), is_main_admin=AsyncMock(return_value=True),
                         is_banned=AsyncMock(return_value=False), main_keyboard=AsyncMock(return_value=None)))
        self.enterContext(patch.object(pos, "CONFIG", {}))
        self.state, self.message = context(), msg()
        self.cb = NS(message=self.message, from_user=self.message.from_user, answer=AsyncMock())

    async def press(self, action):
        self.cb.data = "pos:" + action
        await self.app.position_action(self.cb, self.state)

    async def create(self, title, source="blank"):
        await self.press("new:x")
        for value in (title, "🎬 В команду", "Важное <условие>", "Привет!", "В другой раз", "-"):
            await self.app.position_input(msg(value), self.state)
        nonce = (await self.state.get_data())["position"]["ready"]
        await self.press(f"source:{source}:{nonce}")
        return next(reversed(self.app.RECRUIT_KINDS))

    async def test_wizard_publish_copy_archive_restore(self):
        a = self.app
        k = await self.create("Монтажёр")
        self.assertRegex(k, "^r[0-9a-f]{12}$")
        await self.press("toggle:" + k)
        self.assertEqual(await a.get_setting(k + "_recruitment", "false"), "false")
        self.cb.data = "qe:open:" + k
        await a.edit_recruit_questions(self.cb, self.state)
        self.assertEqual((await self.state.get_data())["editor"]["form"]["steps"], [])
        await a.editor.publish(k, dict(steps=[step("text")], intro="Hello"), None)
        await self.press("notify:" + k)
        await self.press("toggle:" + k)
        self.assertEqual(await a.recruit_round(k), 1)
        await a.recruit_menu(self.message, self.state)
        buttons = self.message.answer.call_args.kwargs["reply_markup"].inline_keyboard
        self.assertIn("recopen_" + k, [b.callback_data for row in buttons for b in row])
        await self.press("copy:" + k)
        await a.position_input(msg("Автор"), self.state)
        copy = next(reversed(a.RECRUIT_KINDS))
        self.assertNotEqual(k, copy)
        self.assertEqual((await a.editor.load(copy, a.RECRUIT_FORMS))[0]["intro"], "Hello")
        await self.press("confirm:" + k)
        self.assertTrue(pos.archived(k))
        await self.press("restore:" + k)
        self.assertFalse(pos.archived(k))
        self.assertEqual(await a.get_setting(k + "_recruitment"), "false")
        await pos.load(a.RECRUIT_KINDS, a.RECRUIT_FORMS)
        self.assertEqual(a.RECRUIT_FORMS[k]["title"], "Монтажёр")

    async def test_offline_snapshot_and_submission(self):
        a = self.app
        k = await self.create("Сценарист")
        await a.editor.publish(k, dict(steps=[step("text"), step("choice", "b", options=["X", "Y"])]), None)
        await a.set_setting(k + "_recruitment", "true")
        await a._recruit_start(k, self.message, self.state)
        db._fall_back()
        await a.recruit_answer(msg("важный ответ"), self.state)
        saved, _ = await drafts.read(11, k)
        self.assertEqual(saved["ri"], 1)
        self.restart_offline()
        await pos.load(a.RECRUIT_KINDS, a.RECRUIT_FORMS)
        _, rev = await a.editor.load(k, a.RECRUIT_FORMS)
        await a.editor.publish(k, dict(steps=[step("number")]), rev)
        self.state = context()
        await a._recruit_start(k, self.message, self.state)
        self.cb.data = f"rd:resume:{k}:{saved['revision']}"
        await a.draft_action(self.cb, self.state)
        resumed = await self.state.get_data()
        self.assertNotEqual(resumed["nonce"], saved["nonce"])
        self.assertEqual(resumed["rform"]["steps"][1]["options"], ["X","Y"])
        self.cb.data = "qa:" + resumed["nonce"] + ":1"
        a.bot.send_message.return_value = NS(message_id=880023)
        await a.recruit_button(self.cb, self.state)
        a.bot.send_message.assert_not_awaited()
        self.cb.data = "qa:" + (await self.state.get_data())["nonce"] + ":send"
        await a.recruit_button(self.cb, self.state)
        self.assertIn("важный ответ", a.bot.send_message.call_args.args[1])
        self.assertEqual(await drafts.read(11, k), (None,None))
        db.reconnect()
        self.assertFalse(db.offline())
        self.assertTrue(await a.app_pending_exists(11,k))
        self.assertEqual(await a.rq.summary(k,0), (1,0,0,1,0))
        app = await a.rq.from_card(880023,11,k)
        self.assertEqual((await drafts.stored(app.id,k))["responses"]["a"]["value"],"важный ответ")

    async def test_round_guard_and_isolation(self):
        a = self.app
        k = await self.create("Аниматор", "actor")
        await a.set_setting(k + "_recruitment", "true")
        await a._recruit_start(k, self.message, self.state)
        await a.recruit_answer(msg("Имя"), self.state)
        data, _ = await drafts.read(11, k)
        self.assertEqual(await drafts.read(12, k), (None,None))
        await a.set_setting(k + "_recruitment", "false")
        await a._recruit_submit_locked(self.message, self.state, self.message.from_user)
        a.bot.send_message.assert_not_awaited()
        await a.set_setting(k + "_recruitment", "true")
        await a.recruit_round_bump(k)
        self.cb.data = f"rd:resume:{k}:{data['revision']}"
        await a.draft_action(self.cb, self.state)
        self.assertIsNone(await self.state.get_state())
        await db._db_exec("UPDATE recruit_drafts SET saved=0 WHERE user_id=%s AND kind=%s", (11,k))
        self.assertEqual(await drafts.read(11,k), (None,None))

    async def test_limit_cooldown_and_permissions(self):
        a = self.app
        k = await self.create("Кастинг", "actor")
        await a.set_setting(k + "_recruitment", "true")
        await pos.store(k, dict(pos.config(k), limit=1, days=3, staff=[33]), a.RECRUIT_KINDS, a.RECRUIT_FORMS)
        a.bot.get_chat_member.return_value = NS(status="member")
        self.assertNotIn(k, await a._allowed_kinds(22))
        self.assertIn(k, await a._allowed_kinds(33))
        a.bot.get_chat_member.return_value = NS(status="left")
        self.assertNotIn(k, await a._allowed_kinds(33))
        self.enterContext(patch.object(a, "_notify_decision", AsyncMock()))
        self.enterContext(patch.object(a, "spawn", lambda coro: coro.close()))
        async def submit(uid):
            row = await db._db_one("INSERT INTO app_history(user_id,kind,round) VALUES (%s,%s,0) RETURNING id", (uid,k))
            return await a.rq.find(row[0])
        db._fall_back()
        await a.rq.decide(await submit(22), "no")
        self.assertIn("подождать", await pos.restriction(k,22,0))
        self.assertTrue(await a._apply_decision(self.cb, await submit(23), "ok", via_queue=True))
        self.assertFalse(await a._apply_decision(self.cb, await submit(24), "ok", via_queue=True))
        self.assertEqual(await a.get_setting(k + "_recruitment"), "false")
        db.reconnect()
        self.assertFalse(db.offline())

    async def test_files_restart_delete_and_new(self):
        a = self.app
        k = await self.create("Фото")
        form = dict(steps=[step("photos", min=1), step("voice", "v"), step("text","x")])
        await a.editor.publish(k,form,None)
        await a.set_setting(k + "_recruitment", "true")
        await a._recruit_start(k, self.message, self.state)
        self.enterContext(patch.object(a, "spawn", lambda coro: coro.close()))
        await a.recruit_answer(msg(photo=[NS(file_id="photo1")]), self.state)
        self.restart_offline()
        data, _ = await drafts.read(11,k)
        self.assertEqual(data["items"], ["photo1"])
        self.state = context()
        self.cb.data = f"rd:resume:{k}:{data['revision']}"
        await a.draft_action(self.cb,self.state)
        self.cb.data = "qa:" + (await self.state.get_data())["nonce"] + ":done"
        await a.recruit_button(self.cb, self.state)
        await a.recruit_answer(msg(voice=NS(file_id="voice1")), self.state)
        saved, _ = await drafts.read(11,k)
        self.assertEqual(saved["responses"]["v"]["file"], "voice1")
        self.cb.data = f"rd:confirmnew:{k}:{saved['revision']}"
        await a.draft_action(self.cb, self.state)
        self.assertEqual(await drafts.read(11,k), (None,None))
        await a.recruit_answer(msg(photo=[NS(file_id="photo2")]), self.state)
        fresh, _ = await drafts.read(11,k)
        self.assertEqual(fresh["items"], ["photo2"])
        self.cb.data = f"rd:confirmdelete:{k}:{saved['revision']}"
        await a.draft_action(self.cb,self.state)
        self.assertEqual((await drafts.read(11,k))[0],fresh)
        self.cb.data = f"rd:confirmdelete:{k}:{fresh['revision']}"
        await a.draft_action(self.cb,self.state)
        db.reconnect()
        self.assertFalse(db.offline())
        self.assertEqual(await drafts.read(11,k), (None,None))

    async def test_username_optional_attempts_and_messages(self):
        a = self.app
        k = await self.create("Дизайнер")
        await self.press("username:" + k)
        await self.press("attempts:" + k)
        await a.position_input(msg("1"), self.state)
        await a.editor.publish(k, dict(steps=[step("text")]), None)
        await a.set_setting(k + "_recruitment", "true")
        m = msg("Заявка")
        m.from_user.username = None
        a.bot.send_message.return_value = NS(message_id=880024)
        await a._recruit_start(k, m, self.state)
        await a.recruit_answer(m, self.state)
        self.cb.from_user = m.from_user
        a.bot.send_message.assert_not_awaited()
        self.cb.data = "qa:" + (await self.state.get_data())["nonce"] + ":send"
        await a.recruit_button(self.cb, self.state)
        self.assertIn("ID 11", a.bot.send_message.call_args.args[1])
        self.assertIn("попытки", await pos.restriction(k,11,0))
        app = await a.rq.from_card(880024,11,k)
        send = self.enterContext(patch.object(a, "_send_retry", AsyncMock()))
        self.cb.message.chat.id = a.ADMIN_CHAT_ID
        self.cb.message.message_id = 880024
        await a._notify_decision(self.cb, app, False)
        self.assertEqual(send.await_args_list[0].args[1], "В другой раз")

    async def click(self, action):
        self.cb.data = "qa:" + (await self.state.get_data())["nonce"] + ":" + action
        await self.app.recruit_button(self.cb, self.state)

    async def test_link_review_edit_resume_archive_retention(self):
        a = self.app
        k = await self.create("Автор")
        await a.editor.publish(k, dict(steps=[step("text"), step("voice", "b")]), None)
        await a.set_setting(k + "_recruitment", "true")
        self.enterContext(patch.object(a, "_bot_username", AsyncMock(return_value="TestBot")))
        await self.press("link:" + k)
        self.assertEqual(self.message.edit_text.call_args.args[0], "https://t.me/TestBot?start="+k)
        await a.start_cmd(self.message, self.state, NS(args=k))
        await a.recruit_answer(msg("Первый ответ"), self.state)
        self.assertIn("2. b — 1", await drafts.analytics(k,0))
        await a.recruit_answer(msg(voice=NS(file_id="audio")), self.state)
        old = (await self.state.get_data())["nonce"]
        await self.click("edit0")
        await a.recruit_answer(msg("Правка"), self.state)
        self.cb.data = f"qa:{old}:send"
        await a.recruit_button(self.cb, self.state)
        await self.click("cancel")
        saved, _ = await drafts.read(11,k)
        self.assertTrue(saved["complete"])
        self.assertIn("Проверка ответов — 1", await drafts.analytics(k,0))
        self.cb.data = f"rd:resume:{k}:{saved['revision']}"
        await a.draft_action(self.cb, self.state)
        a.bot.send_message.assert_not_awaited()
        a.bot.send_message.return_value = NS(message_id=880030)
        await self.click("send")
        app = await a.rq.from_card(880030,11,k)
        self.assertIn("Начато: 1 · Отправлено: 1", await drafts.analytics(k,0))
        self.assertIn("Начато: 0", await drafts.analytics(k,1))
        await a.rq.decide(app, "no")
        self.message.reply = AsyncMock()
        a.bot.reset_mock()
        await a._show_copy(self.message, app.id, [], 42)
        a.bot.send_message.assert_not_awaited()
        await a._show_copy(self.message, app.id, [k], 42)
        self.assertEqual(a.bot.send_voice.call_args.args, (42,"audio"))
        self.assertIn("Правка", a.bot.send_message.call_args.args[1])
        self.assertIsNone(a.bot.send_message.call_args.kwargs["reply_markup"])
        await db._db_exec("UPDATE recruit_records SET updated=0 WHERE kind=%s", (k,))
        self.assertIsNone(await drafts.stored(app.id,k))
        await drafts.cleanup()
        self.assertEqual(await db._db_one("SELECT payload,application_id FROM recruit_records WHERE kind=%s",(k,)),(None,None))

    async def test_private_sandbox(self):
        a = self.app
        k = await self.create("Тест")
        await a.editor.publish(k, dict(steps=[step("voice")]), None)
        self.enterContext(patch.object(a, "_make_team_link", AsyncMock()))
        await self.press("test:"+k)
        await a.recruit_answer(msg(voice=NS(file_id="v")), self.state)
        await self.click("send")
        self.assertEqual(a.bot.send_voice.call_args.args, (11,"v"))
        self.assertEqual(a.bot.send_message.call_args.args[0], 11)
        self.assertIn("В другой раз", self.message.answer.call_args.args[0])
        a._make_team_link.assert_not_awaited()
        self.assertEqual(await drafts.read(11,k), (None,None))
        self.assertIn("Начато: 0", await drafts.analytics(k,0))
        self.assertFalse(await a.app_pending_exists(11,k))
        self.assertFalse(await a.app_history_rows(11,k))

    async def test_versions_limit_restore_and_stale(self):
        a = self.app
        k = await self.create("История")
        raw = None
        for i in range(13):
            await a.editor.publish(k,dict(steps=[step("text",str(i))]),raw)
            form, raw = await a.editor.load(k,a.RECRUIT_FORMS)
        self.assertNotIn("history",form)
        await self.press("versions:"+k)
        buttons = self.message.edit_text.call_args.kwargs["reply_markup"].inline_keyboard
        self.assertEqual(len(buttons),11)
        await self.press(buttons[0][0].callback_data[4:])
        rollback = self.message.edit_text.call_args.kwargs["reply_markup"].inline_keyboard[0][0].callback_data[4:]
        await self.press(rollback)
        restored, rev = await a.editor.load(k,a.RECRUIT_FORMS)
        self.assertEqual(restored["steps"][0]["key"],"11")
        await self.press(rollback)
        self.assertEqual((await a.editor.load(k,a.RECRUIT_FORMS))[1],rev)

    async def test_membership_history_offline(self):
        a = self.app
        self.enterContext(patch.object(a, "team_chat_id", return_value=-8872))
        self.enterContext(patch.object(a, "_team_status", AsyncMock(return_value="left")))
        for status, actor in (("left", 11),("kicked", 99)):
            await db._db_exec("""INSERT INTO team_events(chat_id,user_id,old_status,new_status,actor_id)
                                VALUES (-8872,11,'member',%s,%s)""", (status,actor))
        db._fall_back()
        text = await a._team_history("actor",11)
        self.assertIn("вышел сам",text)
        self.assertIn("заблокирован",text)
        db.reconnect()

    async def test_empty_cancel_and_link_only_announcement(self):
        a = self.app
        await a.set_setting(a.RECRUIT_KINDS["operator"][0], "true")
        await a.start_cmd(self.message, self.state, NS(args="operator"))
        self.assertEqual(self.message.answer.await_args_list[0].args[0],
                         "📝 Вы начали заполнение анкеты на оператора.")
        keyboard = self.message.answer.call_args.kwargs["reply_markup"].inline_keyboard
        self.assertEqual([b.text for row in keyboard for b in row], ["❌ Отменить"])
        self.assertEqual(await drafts.read(11,"operator"), (None,None))
        await self.click("discard")
        self.assertIsNone(await self.state.get_state())
        self.message.answer.reset_mock()
        self.cb.data = "recopen_operator"
        await a.recruit_menu_pick(self.cb, self.state)
        self.message.answer.assert_awaited_once()
        self.assertIn("Вопрос 1", self.message.answer.call_args.args[0])

    async def test_cancel_resumed_draft_offline(self):
        a = self.app
        k = await self.create("Автор текста")
        await a.editor.publish(k, dict(steps=[step("text"),step("text","b")]),None)
        await a.set_setting(k+"_recruitment","true")
        await a._recruit_start(k, self.message, self.state)
        await a.recruit_answer(msg("Ответ"), self.state)
        await self.click("discard")
        stale = self.message.answer.call_args.kwargs["reply_markup"].inline_keyboard[0][0].callback_data
        await self.click("keep")
        await self.click("cancel")
        await a.start_cmd(self.message, self.state, NS(args=k))
        self.cb.data = self.message.answer.call_args.kwargs["reply_markup"].inline_keyboard[0][0].callback_data
        await a.draft_action(self.cb, self.state)
        self.assertIn("продолжили заполнение анкеты на должность «Автор текста»",
                      self.message.answer.await_args_list[-2].args[0])
        await a.recruit_answer(msg("Далее"), self.state)
        self.cb.data = stale
        await a.recruit_button(self.cb, self.state)
        self.assertTrue((await self.state.get_data())["complete"])
        db._fall_back()
        await self.click("discard")
        self.cb.data = self.message.answer.call_args.kwargs["reply_markup"].inline_keyboard[0][0].callback_data
        await a.recruit_button(self.cb, self.state)
        self.assertIsNone(await self.state.get_state())
        self.assertEqual(await drafts.read(11,k), (None,None))
        db.reconnect()
        self.assertEqual(await drafts.read(11,k), (None,None))
        a.bot.send_message.assert_not_awaited()
