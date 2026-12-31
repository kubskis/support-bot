import asyncio
import json
import os
import unittest
from datetime import datetime
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, patch

import database as db
import test_reserve
from test_questions import context, msg


@unittest.skipUnless(os.getenv("TEST_DATABASE_URL"), "requires disposable TEST_DATABASE_URL")
class NightChat(unittest.IsolatedAsyncioTestCase):
    shutdown = test_reserve.TestReserve.shutdown
    restart_offline = test_reserve.TestReserve.restart_offline

    def setUp(self):
        test_reserve.TestReserve.setUp(self)
        a = self.app
        self.enterContext(patch.dict(os.environ, CHANNEL_CHAT_ID="-100111"))
        self.clock = self.enterContext(patch.object(a, "datetime"))
        self.clock.now.return_value.strftime.return_value = "00:00"
        self.bot = AsyncMock()
        self.bot.id = 99
        self.bot.get_chat.side_effect = lambda cid: NS(type="supergroup", title=str(cid),
            permissions=a.ChatPermissions(can_send_messages=True, can_send_photos=cid==-100111,
                                          can_invite_users=cid!=-100111))
        self.bot.get_chat_member.return_value = NS(status="administrator",can_restrict_members=True)
        self.enterContext(patch.multiple(a, bot=self.bot, _SETTINGS={}, _SETTINGS_AT=0, _WORKER_ALERT={},
            NIGHT_LOCK=asyncio.Lock(), _notify_ops=AsyncMock(), is_main_admin=AsyncMock(return_value=True),
            spawn=lambda coro:coro.close()))
        self.message = msg("-100222")
        self.call = NS(from_user=self.message.from_user, message=self.message, answer=AsyncMock())
        self.state = context()

    async def asyncSetUp(self):
        await db._db_exec("DELETE FROM settings WHERE key LIKE %s", ("night_%",))
        await self.app.set_setting("night_on", "true")

    async def test_greeting_preview_save_and_delivery(self):
        a = self.app
        self.call.data = "ny27_edit"
        await a.greeting_menu(self.call,self.state)
        m = msg("🎄 Чат открыт!", entities=[
            a.MessageEntity(type="custom_emoji",offset=0,length=2,custom_emoji_id="123"),
            a.MessageEntity(type="blockquote",offset=0,length=13)])
        await a.greeting_preview(m,self.state)
        preview = m.answer.await_args.kwargs
        self.assertEqual(preview["entities"],m.entities)
        self.assertFalse(await a.get_setting(a.NY_KEY,""))
        self.call.data = preview["reply_markup"].inline_keyboard[0][0].callback_data
        a.is_main_admin.return_value = False
        await a.greeting_save(self.call,self.state)
        self.assertFalse(await a.get_setting(a.NY_KEY,""))
        a.is_main_admin.return_value = True
        await a.greeting_save(self.call,self.state)
        self.restart_offline()
        a._SETTINGS.clear()
        a._SETTINGS_AT = 0
        self.clock.now.return_value = datetime(2027,1,1,tzinfo=a.MSK_TZ)
        await a.night_tick()
        self.assertEqual(self.bot.send_message.await_count,2)
        for c in self.bot.send_message.await_args_list:
            self.assertEqual(c.kwargs,dict(text=m.text,entities=m.entities,parse_mode=None))
        self.call.data = "ny27_reset"
        await a.greeting_menu(self.call,self.state)
        self.assertEqual(await a.get_setting(a.NY_KEY,""),"")
        self.assertNotIn("🚀",a.NEW_YEAR_2027)

    async def test_new_year_once_across_restart(self):
        a = self.app
        self.clock.now.return_value = datetime(2026,12,31,23,59,tzinfo=a.MSK_TZ)
        await a.night_tick()
        self.bot.send_message.assert_not_awaited()
        self.clock.now.return_value = datetime(2027,1,1,tzinfo=a.MSK_TZ)
        await asyncio.gather(a.night_tick(), a.night_tick())
        self.clock.now.assert_called_with(a.MSK_TZ)
        self.assertEqual(self.bot.send_message.await_count,2)
        self.assertEqual({(c.args[0],c.kwargs["text"]) for c in self.bot.send_message.await_args_list},
                         {(-100111,a.NEW_YEAR_2027),(a.NIGHT_DEFAULT,a.NEW_YEAR_2027)})
        self.restart_offline()
        for hour in (3,8,23):
            self.clock.now.return_value = datetime(2027,1,1,hour,tzinfo=a.MSK_TZ)
            await a.night_tick()
        self.bot.set_chat_permissions.assert_not_awaited()
        self.assertEqual(self.bot.send_message.await_count,2)
        self.clock.now.return_value = datetime(2027,1,2,tzinfo=a.MSK_TZ)
        await a.night_tick()
        self.assertEqual(self.bot.set_chat_permissions.await_count,2)
        self.assertFalse(self.bot.set_chat_permissions.await_args.args[1].can_send_messages)

    async def test_new_year_overnight_and_retry(self):
        a = self.app
        await a.set_setting("night_close","22:00")
        self.clock.now.return_value = datetime(2026,12,31,22,tzinfo=a.MSK_TZ)
        await a.night_tick()
        self.bot.set_chat_permissions.assert_not_awaited()
        self.bot.send_message.assert_not_awaited()
        self.clock.now.return_value = datetime(2027,1,1,1,tzinfo=a.MSK_TZ)
        self.bot.send_message.side_effect = [RuntimeError(), None, None]
        await a.night_tick()
        await a.night_tick()
        self.assertEqual([c.args[0] for c in self.bot.send_message.await_args_list],
                         [-100111,a.NIGHT_DEFAULT,-100111])
        self.bot.set_chat_permissions.assert_not_awaited()
        self.clock.now.return_value = datetime(2027,1,1,22,tzinfo=a.MSK_TZ)
        await a.night_tick()
        self.assertEqual(self.bot.set_chat_permissions.await_count,2)

    async def test_close_reopen_restores_each_group_after_restart(self):
        a = self.app
        await asyncio.gather(a.night_tick(), a.night_tick())
        self.assertEqual(self.bot.set_chat_permissions.await_count, 2)
        for call in self.bot.set_chat_permissions.await_args_list:
            self.assertFalse(call.args[1].can_send_messages)
            self.assertFalse(call.args[1].can_send_photos)
        self.restart_offline()
        self.clock.now.return_value.strftime.return_value = "08:00"
        await a.night_tick()
        self.assertEqual(self.bot.set_chat_permissions.await_count, 4)
        perms = {c.args[0]:c.args[1] for c in self.bot.set_chat_permissions.await_args_list[2:]}
        self.assertTrue(perms[-100111].can_send_photos)
        self.assertFalse(perms[-100111].can_invite_users)
        self.assertFalse(perms[-1005620113136].can_send_photos)
        self.assertTrue(perms[-1005620113136].can_invite_users)
        db.reconnect()
        self.assertFalse(db.offline())
        await a.night_tick()
        self.assertEqual(self.bot.set_chat_permissions.await_count, 4)

    async def test_legacy_and_failure_isolation(self):
        a = self.app
        await a.set_setting("night_state","closed")
        await a.set_setting("night_saved_perms",json.dumps(dict(can_send_messages=True,can_send_videos=False)))
        await a.night_tick()
        self.assertEqual(self.bot.set_chat_permissions.await_args.args[0], a.NIGHT_DEFAULT)
        await a.set_setting("night_on", "false")
        self.bot.set_chat_permissions.side_effect = [RuntimeError(), None, None]
        await a.night_tick()
        a._notify_ops.assert_awaited_once()
        groups = await a.night_groups()
        self.assertIn("saved", groups["-100111"])
        self.assertNotIn("saved", groups[str(a.NIGHT_DEFAULT)])
        await a.night_tick()
        cid, perms = self.bot.set_chat_permissions.await_args.args
        self.assertEqual(cid, -100111)
        self.assertFalse(perms.can_send_videos)

    async def test_add_and_remove_while_closed(self):
        a = self.app
        await a.night_add(self.call,self.state)
        self.bot.get_chat_member.return_value.can_restrict_members = False
        await a.night_add_id(self.message,self.state)
        self.assertNotIn("-100222",await a.night_groups())
        self.bot.get_chat_member.return_value.can_restrict_members = True
        await a.night_add_id(self.message,self.state)
        await a.night_tick()
        self.assertEqual(self.bot.set_chat_permissions.await_count,3)
        self.call.data = "night_confirm:-100222"
        self.bot.set_chat_permissions.side_effect = RuntimeError()
        await a.night_remove(self.call)
        self.assertIn("-100222", await a.night_groups())
        self.bot.set_chat_permissions.side_effect = None
        await a.night_remove(self.call)
        self.assertTrue(self.bot.set_chat_permissions.await_args.args[1].can_send_messages)
        self.assertNotIn("-100222", await a.night_groups())
        self.call.data = f"night_confirm:{a.NIGHT_DEFAULT}"
        await a.night_remove(self.call)
        await a.night_tick()
        self.assertEqual(list(await a.night_groups()),["-100111"])

    async def test_denied_and_boundaries(self):
        a = self.app
        a.is_main_admin.return_value = False
        await a.night_add_id(self.message,self.state)
        self.bot.get_chat.assert_not_awaited()
        self.assertFalse(a.night_should_be_closed("23:59","00:00","08:00"))
        self.assertTrue(a.night_should_be_closed("07:59","00:00","08:00"))
        self.assertTrue(a.night_should_be_closed("01:00","23:00","08:00"))
        self.assertFalse(a.night_should_be_closed("08:00","00:00","08:00"))
