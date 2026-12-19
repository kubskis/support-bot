"""One queue per recruitment round, keyed by the application, not its author."""
import asyncio
import time
from typing import NamedTuple

from database import _db_all, _db_one, get_db


OPEN = "NOT COALESCE(decided,FALSE) AND COALESCE(result,'')=''"
FIELDS = "id,user_id,kind,msg_id,COALESCE(round,0),username,full_name,created_at"


class Application(NamedTuple):
    id: int
    uid: int
    kind: str
    mid: int | None
    round: int
    username: str | None
    name: str | None
    created: object


async def summary(kind, rnd):
    return await _db_one(f"""
        SELECT COUNT(*), COUNT(*) FILTER (WHERE result='ok'),
               COUNT(*) FILTER (WHERE result='no'), COUNT(*) FILTER (WHERE {OPEN}),
               COUNT(*) FILTER (WHERE result='archived')
        FROM app_history WHERE kind=%s AND COALESCE(round,0)=%s
    """, (kind, rnd))


async def waiting(kinds):
    if not kinds:
        return []
    marks = ','.join('%s' for _ in kinds)
    rows = await _db_all(f"""SELECT {FIELDS} FROM app_history
        WHERE kind IN ({marks}) AND {OPEN} ORDER BY created_at,id""", tuple(kinds))
    return [Application(*r) for r in rows]


async def find(app_id):
    row = await _db_one(f"SELECT {FIELDS} FROM app_history WHERE id=%s AND {OPEN}", (app_id,))
    return Application(*row) if row else None


async def from_card(mid, uid, kind):
    row = await _db_one(f"""SELECT {FIELDS} FROM app_history
        WHERE msg_id=%s AND user_id=%s AND kind=%s ORDER BY id DESC LIMIT 1""", (mid, uid, kind))
    return Application(*row) if row else None


def _decide(app, result):
    if result not in ("ok", "no", "archived"):
        raise ValueError("unknown application decision")
    with get_db() as conn, conn.cursor() as cur:
        cur.execute(f"""UPDATE app_history SET decided=TRUE,result=%s,decided_at=%s
            WHERE id=%s AND kind=%s AND user_id=%s AND {OPEN} RETURNING id""",
                    (result, int(time.time()), app.id, app.kind, app.uid))
        if not cur.fetchone():
            return False
        # The seven-day submission lock may already belong to a newer card.
        cur.execute("""DELETE FROM applications_pending
            WHERE user_id=%s AND kind=%s
            AND created_at <= (SELECT created_at FROM app_history WHERE id=%s)
            AND NOT EXISTS (SELECT 1 FROM app_history WHERE user_id=%s AND kind=%s AND id>%s)""",
                    (app.uid, app.kind, app.id, app.uid, app.kind, app.id))
        return True


async def decide(app, result):
    return await asyncio.to_thread(_decide, app, result)
