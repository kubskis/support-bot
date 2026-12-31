"""Atomic ticket transitions and message history."""
import asyncio
import database
from safe_logging import event

from database import get_db, _db_exec, _db_one

async def create_ticket(user_id: int, category: str = 'general', card_text: str = None, *, render=None, anonymous=False) -> int:
    def _query():
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO tickets (user_id, status, category, card_text, anonymous, last_actor, created_at, updated_at, last_unassigned_remind, last_idle_remind) "
                    "VALUES (%s, 'pending', %s, %s, %s, 'user', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, NULL) RETURNING ticket_id",
                    (user_id, category, card_text, int(anonymous))
                )
                ticket_id = cur.fetchone()[0]
                if render is not None:
                    cur.execute("UPDATE tickets SET card_text = %s WHERE ticket_id = %s",
                                (render(ticket_id), ticket_id))
                return ticket_id
    tid = await asyncio.to_thread(_query)
    event("new", number=tid)
    return tid



async def touch_ticket(ticket_id: int, actor: str = "user"):
    await _db_exec("""
        UPDATE tickets SET updated_at = CURRENT_TIMESTAMP, last_actor = %s,
            reminded_idle = FALSE, last_idle_remind = NULL, user_close_offered = FALSE
        WHERE ticket_id = %s AND status = 'active'
    """, (actor, ticket_id))


async def activate_ticket(ticket_id: int, admin_id: int, message_id: int, kind: str) -> bool:
    # Taking ownership is not a reply to the user.
    taken = await _db_one("""
        UPDATE tickets SET status = 'active', admin_id = %s, last_actor = 'user',
            card_msg_id = %s, card_kind = %s, claim_retry_at = now() + interval '1 minute',
            updated_at = CURRENT_TIMESTAMP, reminded_idle = FALSE,
            last_idle_remind = NULL, user_close_offered = FALSE
        WHERE ticket_id = %s AND COALESCE(status, '') IN ('pending', '')
        RETURNING ticket_id
    """, (admin_id, message_id, kind, ticket_id))
    if taken:
        event("take", number=ticket_id)
    return bool(taken)


async def expire_ticket(ticket_id: int, admin_id: int) -> bool:
    if database.paused():
        return False
    closed = await _db_one("""
        UPDATE tickets SET status = 'closed', updated_at = CURRENT_TIMESTAMP
        WHERE ticket_id = %s AND status = 'active' AND admin_id = %s
          AND claim_retry_at IS NULL AND last_actor = 'admin' AND updated_at <= CURRENT_TIMESTAMP - INTERVAL '24 hours'
        RETURNING ticket_id
    """, (ticket_id, admin_id))
    if closed:
        event("expired", number=ticket_id)
        await tlog(ticket_id, "system", admin_id, "closed")
    return bool(closed)


async def map_message(group_msg_id: int, user_id: int, ticket_id: int, *, player=False, reminder_url=None):
    def _query():
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO message_map (group_message_id, user_id, ticket_id, reminder_url) VALUES (%s, %s, %s, %s) "
                    "ON CONFLICT (group_message_id) DO UPDATE SET user_id = EXCLUDED.user_id, "
                    "ticket_id = EXCLUDED.ticket_id, reminder_url = EXCLUDED.reminder_url",
                    (group_msg_id, user_id, ticket_id, reminder_url)
                )
                if player:
                    cur.execute("""UPDATE tickets SET last_player_msg_id=%s
                        WHERE ticket_id=%s AND user_id=%s AND status='active'
                        AND COALESCE(last_player_msg_id,0)<%s""",
                        (group_msg_id, ticket_id, user_id, group_msg_id))
    await asyncio.to_thread(_query)

async def get_user_by_group_msg(group_msg_id: int):
    def _query():
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT user_id, ticket_id FROM message_map WHERE group_message_id = %s", (group_msg_id,))
                return cur.fetchone()
    return await asyncio.to_thread(_query)

async def get_ticket_messages(ticket_id: int) -> list:
    def _query():
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT group_message_id FROM message_map WHERE ticket_id = %s", (ticket_id,))
                return [row[0] for row in cur.fetchall()]
    return await asyncio.to_thread(_query)

async def get_ticket_info(ticket_id: int):
    def _query():
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT user_id, admin_id, status, card_text FROM tickets WHERE ticket_id = %s", (ticket_id,))
                return cur.fetchone()
    return await asyncio.to_thread(_query)

async def get_active_ticket(user_id: int):
    def _query():
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT ticket_id, admin_id, status, anonymous FROM tickets "
                    "WHERE user_id = %s AND status IN ('pending', 'active') "
                    "ORDER BY ticket_id DESC LIMIT 1",
                    (user_id,)
                )
                return cur.fetchone()
    return await asyncio.to_thread(_query)

async def tlog(ticket_id: int, sender: str, sender_id, text: str = "", media: str = "", via: str = "bot"):
    """Пишет сообщение обращения в базу. Никогда не бросает исключений."""
    try:
        await _db_exec(
            "INSERT INTO ticket_messages (ticket_id, sender, sender_id, text, media, via) VALUES (%s,%s,%s,%s,%s,%s)",
            (int(ticket_id), sender, int(sender_id) if sender_id else None, (text or "")[:4000], media[:20], via[:10]))
    except Exception:
        event("archive", number=ticket_id)

async def close_ticket_db(ticket_id: int, status: str = 'closed', admin_id: int = None):
    def _query():
        with get_db() as conn:
            with conn.cursor() as cur:
                if admin_id:
                    cur.execute(
                        "UPDATE tickets SET status = %s, admin_id = %s, updated_at = CURRENT_TIMESTAMP WHERE ticket_id = %s",
                        (status, admin_id, ticket_id)
                    )
                else:
                    cur.execute(
                        "UPDATE tickets SET status = %s, updated_at = CURRENT_TIMESTAMP WHERE ticket_id = %s",
                        (status, ticket_id)
                    )
    await asyncio.to_thread(_query)
    event("rejected" if status == "rejected" else "closed", number=ticket_id)
    await tlog(ticket_id, "system", admin_id, "closed" if status == "closed" else status)

async def close_assigned(ticket_id, assigned_id, actor_id):
    changed = await _db_one("""UPDATE tickets SET status='closed', admin_id=%s, updated_at=CURRENT_TIMESTAMP
        WHERE ticket_id=%s AND status='active' AND admin_id=%s RETURNING ticket_id""",
        (actor_id, ticket_id, assigned_id))
    if changed:
        event("closed", number=ticket_id)
        await tlog(ticket_id, "system", actor_id, "closed")
    return bool(changed)


async def reject_pending(ticket_id, admin_id):
    changed = await _db_one("""
        UPDATE tickets SET status='rejected', admin_id=%s, updated_at=CURRENT_TIMESTAMP
        WHERE ticket_id=%s AND COALESCE(status,'') IN ('pending','') RETURNING ticket_id
    """, (admin_id, ticket_id))
    if changed:
        event("rejected", number=ticket_id)
        await tlog(ticket_id, "system", admin_id, "rejected")
    return bool(changed)


async def retry_missing_cards(send):
    # Claim one batch without keeping a transaction open during Telegram calls.
    from database import _db_all
    rows = await _db_all("""
        WITH batch AS (
            SELECT ticket_id FROM tickets WHERE status='pending' AND card_msg_id IS NULL
              AND card_text IS NOT NULL AND last_unassigned_remind < now() - interval '2 minutes'
            ORDER BY last_unassigned_remind LIMIT 10 FOR UPDATE SKIP LOCKED
        )
        UPDATE tickets t SET last_unassigned_remind=now() FROM batch b
        WHERE t.ticket_id=b.ticket_id RETURNING t.ticket_id,t.user_id,t.card_text
    """)
    for ticket_id, user_id, card_text in rows:
        try:
            message = await send(ticket_id, card_text)
            await map_message(message.message_id, user_id, ticket_id)
            await _db_exec("""
                UPDATE tickets SET card_msg_id=%s, card_kind='text', link_msg_id=%s
                WHERE ticket_id=%s AND card_msg_id IS NULL
            """, (message.message_id, message.message_id, ticket_id))
            event("restored", number=ticket_id)
        except Exception:
            event("deferred", number=ticket_id)

async def due_claims():
    from database import _db_all
    return await _db_all("""
        WITH batch AS (
            SELECT ticket_id FROM tickets
            WHERE status='active' AND claim_retry_at <= now()
            ORDER BY claim_retry_at LIMIT 10 FOR UPDATE SKIP LOCKED
        )
        UPDATE tickets t SET claim_retry_at=now()+interval '1 minute'
        FROM batch WHERE t.ticket_id=batch.ticket_id RETURNING t.ticket_id
    """)
