import asyncio
import os
import unittest
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, patch

from aiogram.fsm.context import FSMContext
from aiogram.fsm.storage.base import StorageKey
from aiogram.fsm.storage.memory import MemoryStorage

import question_editor as ed
import questionnaire as qa


def context():
    return FSMContext(MemoryStorage(), StorageKey(bot_id=10, chat_id=11, user_id=11))


def msg(text=None, **kwargs):
    return NS(text=text, answer=AsyncMock(), edit_text=AsyncMock(), edit_reply_markup=AsyncMock(),
              from_user=NS(id=11, username="candidate", full_name="Alice"), chat=NS(type="private"),
              media_group_id=None, **kwargs)


def step(typ, key="a", **kwargs):
    return {**ed.change_type(dict(key=key, prompt="<test>", label=key), typ), **kwargs}


async def editor_and_candidate(self):
    a, s, m = self.app, context(), msg()
    defaults = a.RECRUIT_FORMS
    await a._db_exec("DELETE FROM settings WHERE key='recruit_form_creative'")
    original, rev = await ed.load("creative", defaults)
    self.assertTrue(original["hidden"])
    self.enterContext(patch.object(a, "is_main_admin", AsyncMock(return_value=True)))

    async def press(act):
        d = (await s.get_data()).get("editor")
        nonce = d["nonce"] if d else "open"
        cb = NS(message=m, from_user=m.from_user, data=f"qe:{nonce}:{act}", answer=AsyncMock())
        await a.edit_recruit_questions(cb, s)
        return cb

    await press("creative")
    await press("add")
    await press("type_choice")
    await a.edit_recruit_input(msg("Опыт <&>"), s)
    await a.edit_recruit_input(msg("Есть\nНет"), s)
    await press("up")
    await press("preview0")
    await press("list")
    await press("item1")
    await press("delete")
    await press("remove")
    self.assertTrue((await ed.load("creative", defaults))[0]["hidden"])
    await press("save")
    await press("publish")
    published, rev2 = await ed.load("creative", defaults)
    self.assertFalse(published.get("hidden"))
    self.assertFalse(await ed.publish("creative", original, rev))
    self.assertEqual(published["steps"][0]["options"], ["Есть", "Нет"])
    self.assertEqual(len(published["steps"]), 1)
    self.assertEqual(original["steps"], defaults["creative"]["steps"])
    self.enterContext(patch.object(a, "get_setting", AsyncMock(return_value="true")))
    self.enterContext(patch.object(a, "is_banned", AsyncMock(return_value=False)))
    self.enterContext(patch.object(a, "main_keyboard", AsyncMock(return_value=None)))
    self.enterContext(patch.object(a, "recruit_round", AsyncMock(return_value=1)))
    self.enterContext(patch.object(a, "bot", AsyncMock()))
    a.bot.send_message.return_value = NS(message_id=12344)
    await a.app_pending_clear(11, "creative")
    await a._recruit_start("creative", m, s)
    published["steps"][0]["label"] = "Changed"
    self.assertTrue(await ed.publish("creative", published, rev2))
    nonce = (await s.get_data())["nonce"]
    cb = NS(message=m, from_user=m.from_user, data=f"qa:{nonce}:0", answer=AsyncMock())
    await a.recruit_button(cb, s)
    a.bot.send_message.assert_not_awaited()
    cb.data = "qa:" + (await s.get_data())["nonce"] + ":send"
    await a.recruit_button(cb, s)
    args = a.bot.send_message.call_args
    self.assertIn("Опыт &lt;&amp;&gt;", args.args[1])
    self.assertIn("Есть", args.args[1])
    self.assertNotIn("Changed", args.args[1])
    self.assertTrue(args.kwargs["reply_markup"])
    self.assertTrue(await a.app_pending_exists(11, "creative"))
    self.assertIsNone(await s.get_state())


class TestQuestions(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.state = context()
        self.sent = AsyncMock()
        self.lookup = AsyncMock(return_value=(77, "Test123"))
        self.m = msg()

    async def begin(self, *steps):
        await qa.ask(self.m, self.state, dict(rform={"steps": steps}, responses={}), 0)

    async def click(self, action, nonce=None):
        data = await self.state.get_data()
        c = NS(message=self.m, from_user=self.m.from_user, answer=AsyncMock(),
               data=f"qa:{nonce or data['nonce']}:{action}")
        await qa.button(c, self.state, data, self.sent, AsyncMock())
        return c

    async def answer(self, text=None, **kwargs):
        m = msg(text, **kwargs)
        tasks = []
        await qa.respond(m, self.state, await self.state.get_data(), self.lookup, self.sent, tasks.append)
        await asyncio.gather(*tasks)
        return m

    async def test_number_and_follow(self):
        num = step("number")
        ed.configure(num, "13 90")
        await self.begin(num, step("yesno", "b", follow="Where?"))
        await self.answer("12")
        self.assertEqual((await self.state.get_data())["ri"], 0)
        await self.answer("13")
        await self.click("yes")
        self.sent.assert_not_called()
        await self.answer("Here")
        self.sent.assert_not_awaited()
        await self.click("send")
        self.sent.assert_awaited_once()
        self.assertIn("Here", (await self.state.get_data())["responses"]["b"]["value"])

    async def test_yes_no_without_follow_and_back(self):
        await self.begin(step("yesno"), step("yesno", "b"))
        old = (await self.state.get_data())["nonce"]
        await self.click("yes")
        await self.click("no", old)
        self.sent.assert_not_called()
        await self.click("back")
        await self.click("no")
        await self.click("yes")
        self.assertEqual((await self.state.get_data())["responses"]["a"]["value"], "Нет")
        self.sent.assert_not_awaited()
        await self.click("send")
        self.sent.assert_awaited_once()

    async def test_choice_multi_skip(self):
        opts = ["X", "Y", "Z"]
        await self.begin(step("choice", options=opts), step("multi", "b", options=opts),
                         step("text", "c", skip=True))
        await self.click("1")
        await self.click("done")
        self.assertEqual((await self.state.get_data())["ri"], 1)
        for act in ("0", "2", "0", "1", "done", "skip"):
            await self.click(act)
        d = await self.state.get_data()
        self.assertEqual([r["value"] for r in d["responses"].values()], ["Y", "Y, Z", "Пропущено"])

    async def test_media_questions_do_not_share_counts(self):
        await self.begin(step("photos", min=2), step("photos", "b"), step("video", "c", min_seconds=20))
        await self.answer(photo=[NS(file_id="one")])
        await self.click("done")
        self.assertEqual((await self.state.get_data())["ri"], 0)
        await self.answer(photo=[NS(file_id="two")])
        await self.click("done")
        self.assertFalse((await self.state.get_data())["items"])
        await self.answer(photo=[NS(file_id="three")])
        await self.click("done")
        await self.answer(video=NS(duration=19), video_note=None)
        self.assertFalse((await self.state.get_data())["items"])
        await self.answer(video=NS(duration=20, file_id="v"), video_note=None)
        await self.click("done")
        _, files, _ = qa.results(await self.state.get_data())
        self.assertEqual([len(r["items"]) for _, _, r in files], [2, 1, 1])
        self.sent.assert_not_awaited()
        await self.click("send")
        self.sent.assert_awaited_once()

    async def test_files_links_and_roblox(self):
        await self.begin(step("voice"), step("document", "b"), step("link", "c"), step("roblox", "d"))
        await self.answer(voice=NS(file_id="voice"))
        await self.answer(document=NS(file_id="doc"))
        await self.answer("not a link")
        self.assertEqual((await self.state.get_data())["ri"], 2)
        await self.answer("https://example.org")
        await self.answer("@Test123")
        lines, files, rid = qa.results(await self.state.get_data())
        self.assertEqual(rid, 77)
        self.assertEqual([r["file"] for _, _, r in files], ["voice", "doc"])
        self.assertIn("users/77/profile", lines[-1])

    def test_config_rejects_invalid_values(self):
        for typ, value in [("multi", "a\nA"), ("photos", "11"), ("number", "14 1"),
                           ("video", "0"), ("choice", "a")]:
            with self.assertRaises(ValueError):
                ed.configure(step(typ), value)

    async def test_long_answer_preserved(self):
        await self.begin(step("text"))
        self.assertIn("&lt;test&gt;", self.m.answer.call_args.args[0])
        await self.answer("x" * 4095 + "<")
        parts = qa.pages("Head", qa.results(await self.state.get_data())[0])
        self.assertGreater(len(parts), 1)
        self.assertEqual("".join(parts).count("x"), 4095)
        self.assertTrue(parts[-1].endswith("&lt;"))


@unittest.skipUnless(os.getenv("TEST_DATABASE_URL"), "requires disposable PostgreSQL")
class TestPublishing(unittest.IsolatedAsyncioTestCase):
    @classmethod
    def setUpClass(cls):
        import database
        from psycopg2.pool import ThreadedConnectionPool
        with patch.dict(os.environ, BOT_TOKEN="12345:test", USER_SESSION_STRING=""):
            import bot_app
        cls.app = bot_app
        pool = ThreadedConnectionPool(1, 6, dsn=os.environ["TEST_DATABASE_URL"])
        cls.addClassCleanup(pool.closeall)
        cls.enterClassContext(patch.object(database, "db_pool", pool))
        cls.enterClassContext(patch.object(database, "OWNER_ID", 0))
        database._init_db_sync()

    async def test_full_editor_and_candidate(self):
        await editor_and_candidate(self)

    async def test_permissions(self):
        s, m = context(), msg()
        c = NS(message=m, from_user=m.from_user, data="qe:open:actor", answer=AsyncMock())
        with patch.object(self.app, "is_main_admin", AsyncMock(return_value=False)):
            await self.app.edit_recruit_questions(c, s)
        self.assertIsNone(await s.get_state())
        c.answer.assert_awaited_once()

    async def test_all_forms_and_attachments(self):
        a = self.app
        with patch.object(a, "get_setting", AsyncMock(return_value="false")):
            keyboard = await a.recruit_kb()
        for i, kind in enumerate(a.RECRUIT_KINDS):
            self.assertEqual(keyboard.inline_keyboard[i][1].callback_data, "qe:open:" + kind)
            form = a.RECRUIT_FORMS[kind]
            for index in range(len(form["steps"])):
                self.assertTrue(ed.question(form, index))
        bot = AsyncMock()
        with patch.object(a, "bot", bot):
            await a._recruit_post_card("host", msg().from_user, "test", ["t" * 2000] * 3, [
                ("A", "photos", {"items": ["1", "2"]}),
                ("B", "video", {"items": [{"id": "v"}]}),
                ("C", "voice", {"file": "c"}), ("D", "document", {"file": "d"})])
        self.assertIn("A", bot.send_media_group.call_args.kwargs["media"][0].caption)
        bot.send_video.assert_awaited_once()
        bot.send_voice.assert_awaited_once()
        bot.send_document.assert_awaited_once()
        self.assertIsNone(bot.send_message.await_args_list[0].kwargs["reply_markup"])
        self.assertTrue(bot.send_message.await_args_list[-1].kwargs["reply_markup"])
