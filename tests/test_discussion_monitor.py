import os
import unittest
from datetime import datetime, timezone
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, MagicMock, patch

from telethon import types
from telethon.errors import MsgIdInvalidError
from telethon.tl.functions.channels import GetFullChannelRequest

import discussion_monitor as dm


class DiscussionTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.data = {}
        self.alert = AsyncMock()
        self.now = 1800000000
        self.date = datetime.fromtimestamp(self.now, timezone.utc)
        self.peer = types.InputPeerChannel(100, 1)
        self.group = types.ChannelForbidden(id=200, access_hash=2, title="group")
        self.feed = [NS(id=42, date=self.date, post=True, grouped_id=None,
                        photo=None, video=None, document=None, action=None)]
        self.root = NS(id=17, peer_id=types.PeerChannel(200))
        self.log = []
        self.original = True
        self.responses = [self.root]
        self.calls = []
        self.monitor = self.new_monitor()

    def new_monitor(self):
        async def read(key, default):
            return self.data.get(key,default)

        async def write(key,value):
            self.data[key] = value

        return dm.Monitor(MagicMock(wraps=self, side_effect=self.request),"@beb1sa",read,write,self.alert)

    def is_connected(self):
        return True

    async def get_input_entity(self, channel):
        return self.peer

    async def request(self, request):
        if isinstance(request, GetFullChannelRequest):
            return NS(full_chat=NS(linked_chat_id=200),chats=[self.group])
        self.calls.append(request.msg_id)
        if isinstance(self.responses,Exception):
            raise self.responses
        return NS(messages=self.responses)

    async def iter_messages(self, peer, min_id):
        for m in self.feed:
            if m.id > min_id:
                yield m

    async def get_messages(self, peer, ids=None, limit=None):
        if limit:
            return self.feed[:limit]
        return self.original

    async def iter_admin_log(self, group, **kwargs):
        for e in self.log:
            yield e

    async def test_schedule_and_delete(self):
        m = self.monitor
        await m.tick(self.now)
        self.assertFalse(self.calls)
        for t in (30,299,300,1200):
            await m.tick(self.now+t)
        self.assertEqual(self.calls,[42]*3)
        await m.on_delete(NS(chat_id=-1000000000200,deleted_ids=[17]))
        self.responses = MsgIdInvalidError(None)
        self.log = [NS(old=self.root, user=types.User(id=1, first_name="<Mod>"),user_id=1,date=self.date)]
        await m.tick(self.now+1210)
        self.alert.assert_not_awaited()
        await m.tick(self.now+1240)
        self.alert.assert_awaited_once()
        text = self.alert.await_args.args[0]
        self.assertIn("&lt;Mod&gt;",text)
        self.assertIn("Последнее наличие поста в группе",text)
        self.assertNotIn("https://",text)
        self.assertEqual(self.alert.await_args.args[1],"https://t.me/beb1sa/42")
        self.assertIn("Запись в журнале: Найдена",text)
        self.assertIn("Время удаления: " + dm.stamp(self.now),text)
        await self.new_monitor().tick(self.now+2200)
        self.alert.assert_awaited_once()

    async def test_early_deletion(self):
        m = self.monitor
        await m.tick(self.now)
        channel = types.PeerChannel(100)
        event = NS(chat_id=-1000000000200, message=NS(id=88, date=self.date,
                   from_id=channel, fwd_from=NS(from_id=channel,channel_post=42)))
        await m.on_message(event)
        await m.on_delete(NS(chat_id=event.chat_id,deleted_ids=[88]))
        self.responses = []
        await m.tick(self.now+10)
        await m.tick(self.now+40)
        self.assertIn("Последнее наличие поста в группе",self.alert.await_args.args[0])

    async def test_missing_album_and_expiry(self):
        self.feed[0].grouped_id = 987
        self.feed.insert(0, NS(**{**vars(self.feed[0]),"id":43}))
        self.responses = []
        await self.monitor.tick(self.now+30)
        await self.monitor.tick(self.now+60)
        self.alert.assert_awaited_once()
        self.assertIn("Не зафиксировано",self.alert.await_args.args[0])
        text = self.alert.await_args.args[0]
        self.assertIn("Альбом",text)
        self.assertIn("Кто удалил: Неизвестно",text)
        self.assertIn("Время удаления: Неизвестно",text)
        self.assertIn("Запись в журнале: Не найдена",text)
        await self.monitor.tick(self.now+dm.DAY)
        self.assertFalse(self.monitor.posts)

    async def test_actor_and_unavailable_log(self):
        m = self.monitor
        p = dict(at=self.now, root=17)
        self.log = [NS(old=self.root, user=types.User(id=1, username="moderator",
                    first_name="Name"),date=self.date)]
        self.assertEqual((await m.audit(p))["actor"],"@moderator")
        self.log = None
        self.assertEqual((await m.audit(p))["status"],"Не удалось проверить журнал")
        self.assertEqual(dm.stamp(1798750800),"01.01.2027 в 00:00:00 МСК")

    async def test_no_false_alerts(self):
        m = self.monitor
        self.data[dm.ENABLED] = "false"
        await m.tick(self.now+30)
        self.assertFalse(self.calls)
        self.data[dm.ENABLED] = "true"
        self.responses = TimeoutError()
        with self.assertRaises(RuntimeError):
            await m.tick(self.now+60)
        self.responses = []
        await m.tick(self.now+120)
        self.original = None
        await m.tick(self.now+150)
        self.alert.assert_not_awaited()

    async def test_destination_and_access(self):
        with patch.dict(os.environ,BOT_TOKEN="12345:test"):
            import bot_app as a
        call = NS(from_user=NS(id=100),answer=AsyncMock(),message=AsyncMock())
        async def run(m):
            await m.notify("warning")
            self.assertIsNone(a.bot.send_message.await_args.kwargs["reply_markup"])
            await m.notify("alert","https://t.me/beb1sa/42")
        with patch.object(dm.Monitor,"run",run), patch.multiple(a,bot=AsyncMock(),
                get_setting=AsyncMock(return_value="true"),set_setting=AsyncMock(),
                is_main_admin=AsyncMock(return_value=False)):
            await a.discussion_worker()
            self.assertEqual(a.bot.send_message.await_args.args,(a.ADMIN_CHAT_ID,"alert"))
            button = a.bot.send_message.await_args.kwargs["reply_markup"].inline_keyboard[0][0]
            self.assertEqual(button.url,"https://t.me/beb1sa/42")
            await a.toggle_discussions(call)
            a.set_setting.assert_not_awaited()
            a.is_main_admin.return_value = True
            await a.toggle_discussions(call)
            a.set_setting.assert_awaited_once_with(dm.ENABLED,"false")
