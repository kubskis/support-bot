"""Read-only checks of channel posts and their linked comment threads."""
import asyncio
import html
import json
import time
from datetime import datetime, timedelta, timezone

from telethon import events, utils
from telethon.errors import FloodWaitError, MsgIdInvalidError
from telethon.tl.functions.channels import GetFullChannelRequest
from telethon.tl.functions.messages import GetDiscussionMessageRequest

ENABLED = "discussion_monitor_on"
STATE = "discussion_monitor_v1"
DAY = 86400
MSK = timezone(timedelta(hours=3))


def stamp(ts):
    return datetime.fromtimestamp(ts, MSK).strftime("%d.%m.%Y в %H:%M:%S МСК")


def report(channel, p, audit):
    if p.get("seen"):
        presence = f"✅ <b>Последнее наличие поста в группе</b>\n{stamp(p['seen'])}"
    else:
        presence = "🔍 <b>Появление поста в группе</b>\nНе зафиксировано"
    return (
        "⚠️ <b>Обнаружена проблема с публикацией</b>\n\n"
        f"📢 <b>Канал:</b> {html.escape(channel)}\n"
        f"📝 <b>Тип публикации:</b> {html.escape(p['kind'].capitalize())}\n"
        "💬 <b>Комментарии:</b> Недоступны\n\n"
        f"🕐 <b>Время публикации</b>\n{stamp(p['at'])}\n\n"
        f"{presence}\n\n"
        f"❌ <b>Обнаружено отсутствие поста</b>\n{stamp(p['missing'])}\n\n"
        "🗑 <b>Информация об удалении</b>\n"
        f"├ Кто удалил: {html.escape(audit.get('actor') or 'Неизвестно')}\n"
        f"├ Время удаления: {stamp(audit['time']) if audit.get('time') else 'Неизвестно'}\n"
        f"└ Запись в журнале: {audit['status']}"
    )


def kind(m):
    if m.grouped_id:
        return "альбом"
    if m.photo:
        return "фото"
    if m.video:
        return "видео"
    return "вложение" if m.document else "текст"


def source(m, channel_id):
    f = getattr(m, "fwd_from", None)
    if getattr(getattr(f, "from_id", None), "channel_id", None) == channel_id:
        return f.channel_post


class Monitor:
    def __init__(self, client, channel, read, write, notify):
        self.client, self.channel = client, channel
        self.read, self.write, self.notify = read, write, notify
        self.posts = {}
        self.scan_at = self.link_at = self.latest = 0
        self.peer = self.group = None
        self.deleted = set()
        self.forwards = {}
        self.active = False
        self.last_warning = 0

    async def on_message(self, event):
        if not self.active:
            return
        if event.chat_id == utils.get_peer_id(self.peer):
            self.scan_at = 0
        elif event.chat_id == utils.get_peer_id(self.group):
            # Manual forwards have a different sender. Record the automatic
            # copy even if it disappears before the first scheduled check.
            msg = event.message
            mid = source(msg, self.peer.channel_id)
            if mid and getattr(msg.from_id, "channel_id", None) == self.peer.channel_id:
                self.forwards[mid] = (msg.id, int(msg.date.timestamp()))
                self.scan_at = 0

    async def on_delete(self, event):
        if self.active and event.chat_id == utils.get_peer_id(self.group):
            roots = {p.get("root") for p in self.posts.values()}
            roots.update(mid for mid, _ in self.forwards.values())
            self.deleted.update(roots.intersection(event.deleted_ids))

    async def connect(self, now):
        peer = await self.client.get_input_entity(self.channel)
        full = await self.client(GetFullChannelRequest(peer))
        gid = full.full_chat.linked_chat_id
        if not gid:
            raise ValueError("No discussion group")
        group = next(c for c in full.chats if c.id == gid)
        if not self.active or self.group.id != gid or self.peer.channel_id != peer.channel_id:
            state = json.loads(await self.read(STATE, "") or "{}")
            self.posts = state.get("posts", {}) if state.get("pair") == [peer.channel_id, gid] else {}
            self.latest = self.scan_at = 0
            self.deleted.clear()
            self.forwards.clear()
        self.peer, self.group = peer, group
        self.link_at = now + 900
        self.active = True

    async def scan(self, now):
        high = self.latest
        # Avoid downloading 100 full messages on every idle poll.
        if self.latest:
            newest = await self.client.get_messages(self.peer, limit=1)
            if newest and newest[0].id <= self.latest:
                self.scan_at = now + 30
                return
        async for m in self.client.iter_messages(self.peer, min_id=self.latest):
            high = max(high, m.id)
            at = int(m.date.timestamp())
            if at + DAY <= now:
                break
            if m.action or not m.post:
                continue
            key = str(m.grouped_id or m.id)
            p = self.posts.setdefault(key, dict(ids=[], at=at, due=at+30, kind=kind(m)))
            if m.id not in p["ids"]:
                p["ids"].append(m.id)
                p["ids"].sort()
        self.latest = high
        self.scan_at = now + 30

    async def audit(self, p):
        try:
            async for e in self.client.iter_admin_log(self.group, delete=True, limit=100):
                if e.date.timestamp() < p["at"]:
                    break
                msg = e.old
                if not msg:
                    continue
                if p.get("root"):
                    if msg.id != p["root"]:
                        continue
                elif not (getattr(msg.from_id, "channel_id", None) == self.peer.channel_id and
                          source(msg, self.peer.channel_id) in p["ids"]):
                    continue
                username = getattr(e.user, "username", None)
                name = f"@{username}" if username else utils.get_display_name(e.user)
                return dict(actor=name, time=e.date.timestamp(), status="Найдена")
        except Exception:
            return dict(status="Не удалось проверить журнал")
        return dict(status="Не найдена")

    async def check(self, p, now):
        # A missing original is not a broken comment section. For an album
        # only one member may expose the discussion thread.
        original = None
        for mid in p["ids"]:
            try:
                result = await self.client(GetDiscussionMessageRequest(self.peer, mid))
            except MsgIdInvalidError:
                pass
            else:
                if result.messages:
                    root = result.messages[-1]
                    if getattr(root.peer_id, "channel_id", None) != self.group.id:
                        self.link_at = 0
                        raise ValueError("Discussion group changed")
                    p.update(root=root.id, seen=now)
                    p.pop("missing", None)
                    p.pop("alert", None)
                    return
            if not original and await self.client.get_messages(self.peer, ids=mid):
                original = mid
        if not original or p.get("alert"):
            return
        if "missing" not in p:
            p["missing"] = now
            p["due"] = now + 30
            return
        if now - p["missing"] < 30:
            p["due"] = p["missing"] + 30
            return
        audit = await self.audit(p)
        link = f"https://t.me/{self.channel.lstrip('@')}/{original}"
        if await self.read(ENABLED, "true") != "true":
            return
        await self.notify(report(self.channel, p, audit), link)
        p["alert"] = True

    async def tick(self, now):
        if await self.read(ENABLED, "true") != "true":
            self.active = False
            return
        if not self.client or not self.client.is_connected():
            raise ConnectionError
        if not self.active or now >= self.link_at:
            await self.connect(now)
        if now >= self.scan_at:
            await self.scan(now)
        for p in self.posts.values():
            for mid in p["ids"]:
                copy = self.forwards.pop(mid, None)
                if copy and not p.get("root"):
                    p.update(root=copy[0], seen=copy[1])
        self.forwards = {k:v for k,v in self.forwards.items() if now - v[1] < 300}
        deleted, self.deleted = self.deleted, set()
        failed = False
        for key, p in list(self.posts.items()):
            if now >= p["at"] + DAY:
                del self.posts[key]
                continue
            if now < p["due"] and p.get("root") not in deleted:
                continue
            if await self.read(ENABLED, "true") != "true":
                break
            p["due"] = p["at"] + 300 if now < p["at"] + 300 else now + 900
            try:
                await self.check(p, now)
            except FloodWaitError:
                p["due"] = now + 60
                raise
            except Exception:
                p["due"] = now + 60
                failed = True
        snapshot = json.dumps(dict(pair=[self.peer.channel_id,self.group.id], posts=self.posts))
        if snapshot != await self.read(STATE, ""):
            await self.write(STATE, snapshot)
        if failed:
            raise RuntimeError("Discussion check failed")

    async def run(self):
        if self.client:
            self.client.add_event_handler(self.on_message, events.NewMessage())
            self.client.add_event_handler(self.on_delete, events.MessageDeleted())
        try:
            failures = 0
            while True:
                delay = 5
                try:
                    await asyncio.wait_for(self.tick(int(time.time())), 90)
                    failures = 0
                except Exception as exc:
                    failures += 1
                    delay = max(30, exc.seconds if isinstance(exc, FloodWaitError) else 0)
                    if failures >= 3 and time.time() - self.last_warning > 3600:
                        self.last_warning = time.time()
                        await self.notify("⚠️ Проверка комментариев временно недоступна. "
                                          "Проверьте подключение юзербота, доступ к каналу и привязку группы.")
                await asyncio.sleep(delay)
        finally:
            if self.client:
                self.client.remove_event_handler(self.on_message)
                self.client.remove_event_handler(self.on_delete)
