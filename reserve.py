"""Persistent support snapshot for a single bot process. No Telegram replay."""
import json
import re
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

from psycopg2.extras import execute_batch, execute_values


RECORD_DDL = """CREATE TABLE IF NOT EXISTS recruit_records (
    ref TEXT PRIMARY KEY, kind TEXT NOT NULL, round_no INTEGER NOT NULL,
    started BIGINT NOT NULL, updated BIGINT NOT NULL, question_no INTEGER NOT NULL,
    label TEXT NOT NULL, submitted INTEGER NOT NULL, application_id BIGINT, payload TEXT)"""

KEYS = {
    "recruit_records": "ref",
    "users": "user_id", "settings": "key", "main_admins": "admin_id",
    "admin_agents": "admin_id", "recruiters": "user_id", "testers": "user_id",
    "banned_users": "user_id", "user_notes": "id", "tickets": "ticket_id",
    "message_map": "group_message_id", "pending_rejections": "prompt_message_id",
    "ticket_messages": "id", "applications_pending": "user_id,kind",
    "recruit_subs": "user_id,kind", "app_msgs": "msg_id", "app_history": "id",
    "team_links": "link", "team_joins": "id", "team_events": "id", "admin_log": "id",
}
SERIAL = {t for t, key in KEYS.items() if key in ("id", "ticket_id")}
APPEND_ONLY = {"ticket_messages", "admin_log", "team_joins"}
FILTER = {
    "tickets": "status IN ('pending','active')",
    "message_map": "ticket_id IN (SELECT ticket_id FROM tickets WHERE status IN ('pending','active'))",
    **dict.fromkeys(APPEND_ONLY, "false"),
}
WRITE = re.compile(r"\s*(insert\s+into|update|delete\s+from)\s+(\w+)", re.I)
INTERVAL = re.compile(r"(now\(\)|current_timestamp)\s*([+-])\s*interval\s*'(\d+ \w+)'", re.I)
TYPES = {16: "BOOL", 20: "INTEGER", 21: "INTEGER", 23: "INTEGER", 25: "TEXT",
         1043: "TEXT", 1184: "INSTANT", 1114: "INSTANT"}


class Conflict(Exception):
    """A remote record independently changed. Preserve both versions."""


def scalar(x):
    if isinstance(x, datetime):
        return x.astimezone(timezone.utc).replace(tzinfo=None).isoformat(" ")
    return x


def row_values(row):
    return tuple(map(scalar, row)) if row else None


class Reserve:
    def __init__(self, path):
        path = Path(path)
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        path.touch(mode=0o600, exist_ok=True)
        self.db = sqlite3.connect(path, check_same_thread=False)
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.execute("PRAGMA secure_delete=ON")
        self.db.execute("CREATE TABLE IF NOT EXISTS dirty (tbl TEXT,k TEXT,original TEXT,PRIMARY KEY(tbl,k))")
        self.db.execute("CREATE TABLE IF NOT EXISTS meta (name TEXT PRIMARY KEY,value TEXT)")
        metadata = dict(self.db.execute("SELECT * FROM meta"))
        self.resume_at = float(metadata.get("resume_at", 0))
        self.schema = json.loads(metadata.get("schema", "{}"))
        self.offline = True
        self.db.create_function("offline", 0, lambda: self.offline)

        # First upgrade can occur during an outage on an older snapshot.
        for table, field, kind in (("tickets", "last_player_msg_id", "INTEGER"),
                                   ("tickets", "anonymous", "INTEGER"),
                                   ("users", "anon_question_until", "INTEGER"),
                                   ("message_map", "reminder_url", "TEXT")):
            if not self.schema or field in self.schema[table]:
                continue
            with self.db:
                self.db.execute("BEGIN IMMEDIATE")
                self.db.execute(f"ALTER TABLE {table} ADD COLUMN {field} {kind}")
                self.schema[table][field] = kind
                for op in ("INSERT", "UPDATE", "DELETE"):
                    self.db.execute(f"DROP TRIGGER IF EXISTS track_{table}_{op}")
                self._track(table, KEYS[table], self.schema[table])
                self.db.execute("""UPDATE dirty SET original=json_insert(original,'$[#]',NULL)
                                   WHERE tbl=? AND original IS NOT NULL""", (table,))
                self.db.execute("UPDATE meta SET value=? WHERE name='schema'", (json.dumps(self.schema),))

        if self.schema and ("recruit_drafts" in self.schema or "decided_at" not in self.schema["app_history"]):
            with self.db:
                self.db.execute("BEGIN IMMEDIATE")
                if "recruit_drafts" in self.schema:
                    self.db.execute("DROP TABLE IF EXISTS recruit_drafts")
                    self.db.execute("DELETE FROM dirty WHERE tbl='recruit_drafts'")
                    del self.schema["recruit_drafts"]
                if "decided_at" not in self.schema["app_history"]:
                    self.db.execute("ALTER TABLE app_history ADD COLUMN decided_at INTEGER")
                    self.schema["app_history"]["decided_at"] = "INTEGER"
                    for op in ("INSERT", "UPDATE", "DELETE"):
                        self.db.execute(f"DROP TRIGGER IF EXISTS track_app_history_{op}")
                    self._track("app_history", "id", self.schema["app_history"])
                    self.db.execute("""UPDATE dirty SET original=json_insert(original,'$[#]',NULL)
                                       WHERE tbl='app_history' AND original IS NOT NULL""")
                self.db.execute("UPDATE meta SET value=? WHERE name='schema'", (json.dumps(self.schema),))

        if self.schema and "recruit_records" not in self.schema:
            with self.db:
                self.db.execute("BEGIN IMMEDIATE")
                self.db.execute(RECORD_DDL)
                columns = {row[1]: ("TEXT" if row[2] == "TEXT" else "INTEGER")
                           for row in self.db.execute("PRAGMA table_info(recruit_records)")}
                self.schema["recruit_records"] = columns
                self._track("recruit_records", "ref", columns)
                self.db.execute("UPDATE meta SET value=? WHERE name='schema'", (json.dumps(self.schema),))

    def _track(self, table, key, columns):
        for op in ("INSERT", "UPDATE", "DELETE"):
            ref = "NEW" if op == "INSERT" else "OLD"
            keys = ",".join(f"{ref}.{c}" for c in key.split(","))
            before = "NULL" if op == "INSERT" else "json_array(" + ",".join(f"OLD.{c}" for c in columns) + ")"
            self.db.execute(f"""CREATE TRIGGER track_{table}_{op} AFTER {op} ON {table}
                WHEN offline() BEGIN
                INSERT INTO dirty VALUES ('{table}',json_array({keys}),{before})
                ON CONFLICT(tbl,k) DO NOTHING; END""")

    def seed(self, pg):
        """Atomically replace the snapshot, only after pending edits are synced."""
        if self.db.execute("SELECT 1 FROM dirty LIMIT 1").fetchone():
            raise Conflict()
        schema = {}
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            for table, key in KEYS.items():
                pg.execute(f"SELECT * FROM {table} WHERE " + FILTER.get(table, "true"))
                columns = {d.name: TYPES[d.type_code] for d in pg.description}
                if not all(re.fullmatch("[a-z_][a-z_0-9]*", c) for c in columns):
                    raise ValueError("unexpected column")
                schema[table] = columns
                self.db.execute(f"DROP TABLE IF EXISTS {table}")
                fields = []
                for col, typ in columns.items():
                    suffix = ""
                    if col == key and table in SERIAL:
                        suffix = " PRIMARY KEY AUTOINCREMENT"
                    elif col in ("created_at", "updated_at", "ts"):
                        suffix = " DEFAULT CURRENT_TIMESTAMP"
                    elif typ == "BOOL":
                        suffix = " DEFAULT 0"
                    fields.append(f"{col} {typ}{suffix}")
                if table not in SERIAL:
                    fields.append(f"PRIMARY KEY({key})")
                if table == "admin_agents":
                    fields.append("UNIQUE(agent_number)")
                self.db.execute(f"CREATE TABLE {table} ({','.join(fields)})")
                marks = ','.join('?' for _ in columns)
                self.db.executemany(f"INSERT INTO {table} VALUES ({marks})", map(row_values, pg))
                if table in SERIAL:
                    pg.execute(f"SELECT COALESCE(MAX({key}),0) FROM {table}")
                    self.db.execute("DELETE FROM sqlite_sequence WHERE name=?", (table,))
                    self.db.execute("INSERT INTO sqlite_sequence(name,seq) VALUES (?,?)", (table, pg.fetchone()[0]))
                # Preserve the first before-image, including across process restarts.
                self._track(table, key, columns)
            self.db.execute("CREATE INDEX ticket_owner ON tickets(user_id)")
            self.db.execute("CREATE INDEX by_ticket ON message_map(ticket_id)")
            self.db.execute("CREATE INDEX by_app ON app_history(user_id,kind)")
            self.db.execute("INSERT OR REPLACE INTO meta VALUES ('schema',?)", (json.dumps(schema),))
        self.schema = schema

    def mirror(self, table, deleted, names, rows):
        if not self.offline and table in APPEND_ONLY:
            if rows and not deleted:
                high = max(r[names.index("id")] for r in rows)
                self.db.execute("UPDATE sqlite_sequence SET seq=max(seq,?) WHERE name=?", (high, table))
            return
        if deleted:
            keys = KEYS[table].split(",")
            where = " AND ".join(f"{k}=?" for k in keys)
            self.db.executemany(f"DELETE FROM {table} WHERE {where}",
                                ([r[names.index(k)] for k in keys] for r in rows))
        else:
            marks = ','.join('?' for _ in names)
            sets = ",".join(f"{n}=excluded.{n}" for n in names)
            self.db.executemany(f"INSERT INTO {table} ({','.join(names)}) VALUES ({marks}) "
                                f"ON CONFLICT ({KEYS[table]}) DO UPDATE SET {sets}", map(row_values, rows))

    def flush(self, pg):
        """One PG transaction. A crash after COMMIT is safe: equal rows are skipped."""
        for table, key in KEYS.items():
            entries = self.db.execute("SELECT k,original FROM dirty WHERE tbl=? ORDER BY rowid", (table,))
            if table not in self.schema:
                continue
            columns = self.schema[table]
            keys = key.split(",")
            indices = [list(columns).index(k) for k in keys]
            where = " AND ".join(f"{k}=%s" for k in keys)
            cols = ",".join(columns)
            touched = False
            while batch := entries.fetchmany(200):
                touched = True
                identities = [tuple(json.loads(k)) for k, _ in batch]
                values = tuple(identities) if len(keys) > 1 else tuple(x[0] for x in identities)
                pg.execute(f"SELECT {cols} FROM {table} WHERE ({key}) IN %s FOR UPDATE", (values,))
                rows = {tuple(r[i] for i in indices): row_values(r) for r in pg}
                inserts, updates, deletes = [], [], []
                for identity, (_, before) in zip(identities, batch):
                    local = self.db.execute(f"SELECT {cols} FROM {table} WHERE " + where.replace("%s", "?"),
                                            identity).fetchone()
                    remote = rows.get(identity)
                    if remote == local:
                        continue
                    if remote != (tuple(json.loads(before)) if before else None):
                        raise Conflict()
                    if local is None:
                        deletes.append(identity)
                        continue
                    params = [bool(v) if typ == "BOOL" and v is not None else
                              datetime.fromisoformat(v).replace(tzinfo=timezone.utc) if typ == "INSTANT" and v else v
                              for typ, v in zip(columns.values(), local)]
                    if remote is None:
                        inserts.append(params)
                    else:
                        updates.append(params + list(identity))
                if inserts:
                    execute_values(pg, f"INSERT INTO {table} ({cols}) VALUES %s", inserts)
                if updates:
                    sets = ",".join(f"{c}=%s" for c in columns)
                    execute_batch(pg, f"UPDATE {table} SET {sets} WHERE {where}", updates)
                if deletes:
                    execute_batch(pg, f"DELETE FROM {table} WHERE {where}", deletes)
            if touched and table in SERIAL:
                pg.execute(f"""SELECT setval(pg_get_serial_sequence('{table}','{key}'),
                            GREATEST(MAX({key}), pg_sequence_last_value(pg_get_serial_sequence('{table}','{key}')::regclass),1))
                            FROM {table}""")

    def local(self, sql, args):
        if "last_actor = 'admin'" in sql and "SET status = 'closed'" in sql:
            return []  # expiry query that crossed the failover boundary
        if " = ANY(%s)" in sql and len(args) == 1:
            args = tuple(args[0])
            sql = sql.replace(" = ANY(%s)", " IN (" + ",".join("%s" for _ in args) + ")")
        sql = INTERVAL.sub(lambda m: f"datetime('now','{m[2]}{m[3]}')", sql)
        sql = re.sub(r"now\(\)", "CURRENT_TIMESTAMP", sql, flags=re.I)
        sql = sql.replace("FOR UPDATE SKIP LOCKED", "").replace("UPDATE tickets t SET", "UPDATE tickets AS t SET")
        if "WITH batch AS" in sql:
            sql = sql.replace("RETURNING t.ticket_id,t.user_id,t.card_text", "RETURNING ticket_id,user_id,card_text")
            sql = sql.replace("RETURNING t.ticket_id", "RETURNING ticket_id")
        cur = self.db.execute(sql.replace("%s", "?"), row_values(args) or ())
        if not cur.description:
            return []
        times = [i for i, d in enumerate(cur.description) if d[0] in
                 ("created_at", "updated_at", "ts", "last_idle_remind", "last_unassigned_remind", "claim_retry_at")]
        rows = cur.fetchall()
        if not times:
            return rows
        return [tuple(datetime.fromisoformat(x).replace(tzinfo=timezone.utc) if x and i in times else x
                      for i, x in enumerate(r)) for r in rows]


def projected(sql):
    """Preserve the original RETURNING result, append the full affected row."""
    match = WRITE.match(sql)
    if match and match[2].lower() in KEYS:
        table = alias = match[2].lower()
        delete = match[1].lower().startswith("delete")
    elif "WITH batch AS" in sql and "UPDATE tickets t SET" in sql:
        table, alias, delete = "tickets", "t", False
    else:
        return sql, None, False
    query = sql.rstrip().rstrip(";")
    join = ", " if re.search(r"\bRETURNING\b", sql, re.I) else " RETURNING "
    return query + join + alias + ".*", table, delete
