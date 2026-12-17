"""PostgreSQL pool, schema and common queries."""
import asyncio
from safe_logging import event
import os
import time
from contextlib import contextmanager

import psycopg2.pool

DATABASE_URL = os.getenv("DATABASE_URL")
DB_HOST = os.getenv("DB_HOST", "localhost")
DB_PORT = os.getenv("DB_PORT", "5432")
DB_NAME = os.getenv("DB_NAME", "postgres")
DB_USER = os.getenv("DB_USER", "postgres")
DB_PASSWORD = os.getenv("DB_PASSWORD", "")
DB_SSLMODE = os.getenv("DB_SSLMODE", "prefer")

OWNER_ID = int(os.getenv("ADMIN_ID", "0"))
db_pool = None

def initialize():
    global db_pool
    if db_pool is not None and not db_pool.closed:
        return
    # При старте база может быть временно недоступна: пробуем до 5 минут, а не падаем сразу
    for _attempt in range(30):
        try:
            db_pool = _make_db_pool()
            break
        except psycopg2.OperationalError:
            if _attempt == 29:
                event("db_failed")
                raise
            event("db_retry", number=_attempt + 1)
            time.sleep(10)

    try:
        _init_db_sync()
    except Exception:
        event("db_schema")
        raise
    event("db_ready")

def _make_db_pool():
    # connect_timeout: без него недоступная база держит запрос по 10 минут (так было в логах), с ним ответ придёт за 5 секунд
    if DATABASE_URL:
        return psycopg2.pool.ThreadedConnectionPool(minconn=2, maxconn=20, dsn=DATABASE_URL, sslmode=DB_SSLMODE, connect_timeout=5)
    return psycopg2.pool.ThreadedConnectionPool(minconn=2, maxconn=20, host=DB_HOST, port=DB_PORT, dbname=DB_NAME,
                                                user=DB_USER, password=DB_PASSWORD, sslmode=DB_SSLMODE, connect_timeout=5)

@contextmanager
def get_db():
    conn = db_pool.getconn()
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        db_pool.putconn(conn)

def _init_db_sync():
    with get_db() as conn:
        with conn.cursor() as cursor:
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS user_notes (
                    id SERIAL PRIMARY KEY,
                    user_id BIGINT,
                    note TEXT,
                    author_name TEXT,
                    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
                );
                CREATE TABLE IF NOT EXISTS users (
                    user_id BIGINT PRIMARY KEY
                );
                ALTER TABLE users ADD COLUMN IF NOT EXISTS username TEXT;
                CREATE TABLE IF NOT EXISTS tickets (
                    ticket_id SERIAL PRIMARY KEY,
                    user_id BIGINT,
                    admin_id BIGINT DEFAULT NULL,
                    status TEXT DEFAULT 'pending',
                    category TEXT DEFAULT 'general',
                    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
                    updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
                    last_actor TEXT DEFAULT 'user',
                    reminded_unassigned BOOLEAN DEFAULT FALSE,
                    reminded_idle BOOLEAN DEFAULT FALSE,
                    last_idle_remind TIMESTAMP WITH TIME ZONE DEFAULT NULL,
                    last_unassigned_remind TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
                    card_text TEXT DEFAULT NULL
                );
                CREATE TABLE IF NOT EXISTS message_map (
                    group_message_id BIGINT PRIMARY KEY,
                    user_id BIGINT,
                    ticket_id INTEGER
                );
                CREATE TABLE IF NOT EXISTS banned_users (
                    user_id BIGINT PRIMARY KEY,
                    reason TEXT
                );
                CREATE TABLE IF NOT EXISTS pending_rejections (
                    prompt_message_id BIGINT PRIMARY KEY,
                    ticket_id INTEGER,
                    card_message_id BIGINT,
                    card_text TEXT DEFAULT NULL
                );
                CREATE TABLE IF NOT EXISTS settings (
                    key TEXT PRIMARY KEY,
                    value TEXT
                );
                CREATE TABLE IF NOT EXISTS ratings (
                    ticket_id INTEGER PRIMARY KEY,
                    user_id BIGINT,
                    admin_id BIGINT,
                    score INTEGER,
                    review TEXT
                );
                ALTER TABLE ratings ADD COLUMN IF NOT EXISTS review_at TIMESTAMP WITH TIME ZONE;
                CREATE TABLE IF NOT EXISTS complaint_targets (
                    id SERIAL PRIMARY KEY,
                    ticket_id INTEGER,
                    reporter_id BIGINT,
                    tkey TEXT,
                    nick TEXT,
                    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
                );
                CREATE INDEX IF NOT EXISTS complaint_targets_tkey_idx ON complaint_targets (tkey);
                CREATE TABLE IF NOT EXISTS app_history (
                    id SERIAL PRIMARY KEY,
                    user_id BIGINT NOT NULL,
                    kind TEXT NOT NULL,
                    msg_id BIGINT,
                    round INT DEFAULT 0,
                    username TEXT,
                    full_name TEXT,
                    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
                );
                ALTER TABLE app_history ADD COLUMN IF NOT EXISTS decided BOOLEAN DEFAULT FALSE;
                ALTER TABLE app_history ADD COLUMN IF NOT EXISTS result TEXT;
                ALTER TABLE app_history ADD COLUMN IF NOT EXISTS roblox_id BIGINT;
                CREATE TABLE IF NOT EXISTS team_events (
                    id SERIAL PRIMARY KEY,
                    ts TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
                    chat_id BIGINT,
                    user_id BIGINT,
                    old_status TEXT,
                    new_status TEXT,
                    actor_id BIGINT,
                    actor_name TEXT
                );
                CREATE INDEX IF NOT EXISTS team_events_idx ON team_events (chat_id, user_id);
                CREATE TABLE IF NOT EXISTS team_joins (
                    id SERIAL PRIMARY KEY,
                    ts TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
                    owner_id BIGINT,
                    user_id BIGINT,
                    kind TEXT,
                    username TEXT,
                    full_name TEXT,
                    result TEXT
                );
                CREATE INDEX IF NOT EXISTS app_history_user_idx ON app_history (user_id, kind);
                CREATE TABLE IF NOT EXISTS team_links (
                    link TEXT PRIMARY KEY,
                    user_id BIGINT NOT NULL,
                    kind TEXT,
                    chat_id BIGINT,
                    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
                );
                CREATE TABLE IF NOT EXISTS app_msgs (
                    msg_id BIGINT PRIMARY KEY,
                    card_id BIGINT NOT NULL,
                    user_id BIGINT NOT NULL,
                    kind TEXT
                );
                ALTER TABLE app_msgs ADD COLUMN IF NOT EXISTS role TEXT;
                CREATE TABLE IF NOT EXISTS recruit_subs (
                    user_id BIGINT NOT NULL,
                    kind TEXT NOT NULL,
                    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
                    PRIMARY KEY (user_id, kind)
                );
                CREATE TABLE IF NOT EXISTS publisher_nicks (
                    id BIGSERIAL PRIMARY KEY,
                    user_id BIGINT NOT NULL,
                    nick TEXT NOT NULL,
                    nick_lower TEXT NOT NULL,
                    rbx_id BIGINT,
                    last_used TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
                    UNIQUE (user_id, nick_lower)
                );
                CREATE TABLE IF NOT EXISTS post_log (
                    id BIGSERIAL PRIMARY KEY,
                    kind TEXT NOT NULL,
                    user_id BIGINT NOT NULL,
                    group_msg_id BIGINT NOT NULL,
                    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
                );
                CREATE INDEX IF NOT EXISTS post_log_kind_ts_idx ON post_log (kind, created_at);
                CREATE TABLE IF NOT EXISTS rich_photos (
                    name TEXT PRIMARY KEY,
                    file_id TEXT NOT NULL,
                    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
                );
                CREATE TABLE IF NOT EXISTS channel_stats (
                    day DATE PRIMARY KEY,
                    subs INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS ticket_messages (
                    id BIGSERIAL PRIMARY KEY,
                    ticket_id INTEGER NOT NULL,
                    sender TEXT NOT NULL,
                    sender_id BIGINT,
                    text TEXT DEFAULT '',
                    media TEXT DEFAULT '',
                    via TEXT DEFAULT 'bot',
                    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
                );
                CREATE INDEX IF NOT EXISTS ticket_messages_tid_idx ON ticket_messages (ticket_id, id);
                CREATE TABLE IF NOT EXISTS admin_log (
                    id BIGSERIAL PRIMARY KEY,
                    ts TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
                    actor_id BIGINT,
                    action TEXT NOT NULL,
                    target TEXT DEFAULT '',
                    details TEXT DEFAULT ''
                );
                CREATE INDEX IF NOT EXISTS admin_log_ts_idx ON admin_log (ts DESC);
                CREATE TABLE IF NOT EXISTS main_admins (
                    admin_id BIGINT PRIMARY KEY
                );
                CREATE TABLE IF NOT EXISTS admin_agents (
                    admin_id BIGINT PRIMARY KEY,
                    agent_number INTEGER UNIQUE
                );
                CREATE TABLE IF NOT EXISTS secret_publishers (
                    user_id BIGINT PRIMARY KEY
                );
                CREATE TABLE IF NOT EXISTS recruiters (
                    user_id BIGINT PRIMARY KEY
                );
                CREATE TABLE IF NOT EXISTS testers (
                    user_id BIGINT PRIMARY KEY
                );
                CREATE TABLE IF NOT EXISTS secret_channels (
                    user_id BIGINT PRIMARY KEY,
                    channel_id TEXT
                );
                CREATE TABLE IF NOT EXISTS secret_types (
                    name TEXT PRIMARY KEY,
                    declined TEXT
                );
                CREATE TABLE IF NOT EXISTS special_secret_types (
                    name TEXT PRIMARY KEY
                );
                CREATE TABLE IF NOT EXISTS secret_posts (
                    id SERIAL PRIMARY KEY,
                    user_id BIGINT,
                    channel_id TEXT,
                    message_id BIGINT,
                    secret_type TEXT,
                    base_text TEXT,
                    is_expired BOOLEAN DEFAULT FALSE,
                    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
                );
                -- ТАБЛИЦЫ ДЛЯ САБОТЕРА
                CREATE TABLE IF NOT EXISTS saboteur_posts (
                    id SERIAL PRIMARY KEY,
                    channel_id TEXT,
                    message_id BIGINT,
                    is_active BOOLEAN DEFAULT TRUE,
                    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
                );
                CREATE TABLE IF NOT EXISTS saboteur_servers (
                    id SERIAL PRIMARY KEY,
                    post_id INTEGER REFERENCES saboteur_posts(id) ON DELETE CASCADE,
                    user_id BIGINT,
                    roblox_nick TEXT,
                    tg_user TEXT,
                    link TEXT,
                    search_method TEXT,
                    accepts_friends TEXT,
                    is_active BOOLEAN DEFAULT TRUE,
                    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
                );
                CREATE TABLE IF NOT EXISTS farm_posts (
                    id SERIAL PRIMARY KEY,
                    channel_id TEXT,
                    message_id BIGINT DEFAULT 0,
                    is_active BOOLEAN DEFAULT TRUE,
                    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
                );
                CREATE TABLE IF NOT EXISTS farm_servers (
                    id SERIAL PRIMARY KEY,
                    post_id INTEGER REFERENCES farm_posts(id) ON DELETE CASCADE,
                    user_id BIGINT,
                    roblox_nick TEXT,
                    tg_user TEXT,
                    sections_count INTEGER,
                    link TEXT,
                    is_active BOOLEAN DEFAULT TRUE,
                    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
                );
                ALTER TABLE farm_servers ADD COLUMN IF NOT EXISTS accepts_friends TEXT DEFAULT 'Не принимает';
                ALTER TABLE farm_servers ADD COLUMN IF NOT EXISTS effects_allowed BOOLEAN DEFAULT FALSE;
                CREATE TABLE IF NOT EXISTS prelink_users (
                    user_id BIGINT PRIMARY KEY,
                    added_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
                );
                ALTER TABLE prelink_users ADD COLUMN IF NOT EXISTS expires_at TIMESTAMP WITH TIME ZONE;
                ALTER TABLE secret_posts ADD COLUMN IF NOT EXISTS link TEXT;
                ALTER TABLE saboteur_servers ADD COLUMN IF NOT EXISTS ended_at TIMESTAMP WITH TIME ZONE;
                ALTER TABLE farm_servers ADD COLUMN IF NOT EXISTS ended_at TIMESTAMP WITH TIME ZONE;
                CREATE TABLE IF NOT EXISTS prelink_msgs (
                    id SERIAL PRIMARY KEY,
                    kind TEXT NOT NULL,
                    rec_id BIGINT NOT NULL,
                    user_id BIGINT NOT NULL,
                    message_id BIGINT NOT NULL,
                    has_photo BOOLEAN DEFAULT FALSE,
                    label TEXT,
                    text TEXT,
                    closed BOOLEAN DEFAULT FALSE
                );
                ALTER TABLE prelink_msgs ADD COLUMN IF NOT EXISTS link TEXT;
                CREATE INDEX IF NOT EXISTS prelink_msgs_rec ON prelink_msgs (kind, rec_id);
                ALTER TABLE prelink_users ADD COLUMN IF NOT EXISTS is_test BOOLEAN DEFAULT FALSE;
                ALTER TABLE prelink_users ADD COLUMN IF NOT EXISTS renew_reminded_for TIMESTAMP WITH TIME ZONE;
                CREATE TABLE IF NOT EXISTS mutator_badges (
                    id SERIAL PRIMARY KEY,
                    user_id BIGINT,
                    channel_id TEXT,
                    message_id BIGINT,
                    link TEXT,
                    is_expired BOOLEAN DEFAULT FALSE,
                    attempts INTEGER DEFAULT 0,
                    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
                );
                CREATE TABLE IF NOT EXISTS shop_services (
                    id SERIAL PRIMARY KEY,
                    title TEXT NOT NULL,
                    description TEXT DEFAULT '',
                    kind TEXT DEFAULT 'custom',
                    is_active BOOLEAN DEFAULT TRUE,
                    sort INTEGER DEFAULT 0,
                    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
                );
                CREATE TABLE IF NOT EXISTS shop_tariffs (
                    id SERIAL PRIMARY KEY,
                    service_id INTEGER REFERENCES shop_services(id) ON DELETE CASCADE,
                    label TEXT NOT NULL,
                    stars INTEGER NOT NULL,
                    days INTEGER,
                    is_active BOOLEAN DEFAULT TRUE,
                    sort INTEGER DEFAULT 0
                );
                CREATE TABLE IF NOT EXISTS shop_payments (
                    id SERIAL PRIMARY KEY,
                    user_id BIGINT,
                    service_id INTEGER,
                    tariff_id INTEGER,
                    service_title TEXT,
                    tariff_label TEXT,
                    stars INTEGER,
                    charge_id TEXT UNIQUE,
                    status TEXT DEFAULT 'paid',
                    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
                );
                CREATE TABLE IF NOT EXISTS shop_promos (
                    id SERIAL PRIMARY KEY,
                    code TEXT UNIQUE NOT NULL,
                    percent INTEGER NOT NULL,
                    service_id INTEGER REFERENCES shop_services(id) ON DELETE CASCADE,
                    expires_at TIMESTAMP WITH TIME ZONE,
                    max_uses INTEGER,
                    uses INTEGER DEFAULT 0,
                    is_active BOOLEAN DEFAULT TRUE,
                    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
                );
                CREATE TABLE IF NOT EXISTS shop_promo_users (
                    promo_id INTEGER REFERENCES shop_promos(id) ON DELETE CASCADE,
                    user_id BIGINT,
                    activated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
                    used_at TIMESTAMP WITH TIME ZONE,
                    PRIMARY KEY (promo_id, user_id)
                );
                CREATE TABLE IF NOT EXISTS shop_promo_cooldowns (
                    promo_id INTEGER REFERENCES shop_promos(id) ON DELETE CASCADE,
                    user_id BIGINT,
                    until TIMESTAMP WITH TIME ZONE NOT NULL,
                    PRIMARY KEY (promo_id, user_id)
                );
                CREATE TABLE IF NOT EXISTS applications_pending (
                    user_id BIGINT,
                    kind TEXT,
                    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
                    PRIMARY KEY (user_id, kind)
                );
                CREATE TABLE IF NOT EXISTS secret_apply_attempts (
                    user_id BIGINT,
                    epoch INTEGER,
                    cnt INTEGER DEFAULT 0,
                    PRIMARY KEY (user_id, epoch)
                );
                CREATE TABLE IF NOT EXISTS researcher_badges (
                    id SERIAL PRIMARY KEY,
                    user_id BIGINT,
                    channel_id TEXT,
                    message_id BIGINT,
                    link TEXT,
                    is_closed BOOLEAN DEFAULT FALSE,
                    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
                );
            """)

            cursor.execute("""
                ALTER TABLE shop_services ADD COLUMN IF NOT EXISTS addon_enabled BOOLEAN DEFAULT FALSE;
                ALTER TABLE shop_services ADD COLUMN IF NOT EXISTS addon_title TEXT DEFAULT '';
                ALTER TABLE shop_services ADD COLUMN IF NOT EXISTS addon_question TEXT DEFAULT '';
                ALTER TABLE shop_services ADD COLUMN IF NOT EXISTS addon_stars INTEGER DEFAULT 0;
                ALTER TABLE shop_payments ADD COLUMN IF NOT EXISTS addon_title TEXT;
                ALTER TABLE shop_payments ADD COLUMN IF NOT EXISTS addon_stars INTEGER DEFAULT 0;
                ALTER TABLE shop_payments ADD COLUMN IF NOT EXISTS promo_code TEXT;
                ALTER TABLE shop_payments ADD COLUMN IF NOT EXISTS discount_pct INTEGER DEFAULT 0;
                ALTER TABLE shop_payments ADD COLUMN IF NOT EXISTS kind TEXT;
                ALTER TABLE shop_payments ADD COLUMN IF NOT EXISTS grant_days INTEGER;
                CREATE TABLE IF NOT EXISTS shop_blremove_orders (
                    id SERIAL PRIMARY KEY,
                    charge_id TEXT UNIQUE,
                    user_id BIGINT NOT NULL,
                    attempts INTEGER DEFAULT 0,
                    status TEXT DEFAULT 'waiting',
                    nick TEXT,
                    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
                );
                ALTER TABLE shop_promos ADD COLUMN IF NOT EXISTS for_user BIGINT;
                ALTER TABLE shop_promos ADD COLUMN IF NOT EXISTS tariff_id INTEGER REFERENCES shop_tariffs(id) ON DELETE CASCADE;
                ALTER TABLE shop_promo_users ADD COLUMN IF NOT EXISTS reminders INTEGER DEFAULT 0;
                ALTER TABLE secret_posts ADD COLUMN IF NOT EXISTS photo_id TEXT;
                ALTER TABLE secret_posts ADD COLUMN IF NOT EXISTS publish_due TIMESTAMP WITH TIME ZONE;
                ALTER TABLE saboteur_posts ADD COLUMN IF NOT EXISTS publish_due TIMESTAMP WITH TIME ZONE;
                ALTER TABLE farm_posts ADD COLUMN IF NOT EXISTS publish_due TIMESTAMP WITH TIME ZONE;
                CREATE TABLE IF NOT EXISTS referrals (
                    invitee_id BIGINT PRIMARY KEY,
                    referrer_id BIGINT NOT NULL,
                    status TEXT DEFAULT 'pending',
                    created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
                    subscribed_at TIMESTAMP WITH TIME ZONE,
                    confirmed_at TIMESTAMP WITH TIME ZONE,
                    checked_at TIMESTAMP WITH TIME ZONE
                );
                CREATE INDEX IF NOT EXISTS referrals_referrer_idx ON referrals (referrer_id, status);
                CREATE TABLE IF NOT EXISTS ref_users (
                    user_id BIGINT PRIMARY KEY,
                    rewards INTEGER DEFAULT 0
                );
                CREATE TABLE IF NOT EXISTS delayed_publishes (
                    token TEXT PRIMARY KEY,
                    kind TEXT,
                    user_id BIGINT,
                    user_name TEXT,
                    user_username TEXT,
                    data TEXT,
                    run_at TIMESTAMP WITH TIME ZONE,
                    chat_id BIGINT,
                    msg_id BIGINT,
                    status TEXT DEFAULT 'pending'
                );
                ALTER TABLE tickets ADD COLUMN IF NOT EXISTS category TEXT DEFAULT 'general';
                ALTER TABLE tickets ADD COLUMN IF NOT EXISTS created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP;
                ALTER TABLE tickets ADD COLUMN IF NOT EXISTS updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP;
                ALTER TABLE tickets ADD COLUMN IF NOT EXISTS last_actor TEXT DEFAULT 'user';
                ALTER TABLE tickets ADD COLUMN IF NOT EXISTS reminded_unassigned BOOLEAN DEFAULT FALSE;
                ALTER TABLE tickets ADD COLUMN IF NOT EXISTS reminded_idle BOOLEAN DEFAULT FALSE;
                ALTER TABLE tickets ADD COLUMN IF NOT EXISTS last_idle_remind TIMESTAMP WITH TIME ZONE DEFAULT NULL;
                ALTER TABLE tickets ADD COLUMN IF NOT EXISTS last_unassigned_remind TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP;
                ALTER TABLE tickets ADD COLUMN IF NOT EXISTS card_text TEXT DEFAULT NULL;
                ALTER TABLE tickets ADD COLUMN IF NOT EXISTS card_msg_id BIGINT DEFAULT NULL;
                ALTER TABLE tickets ADD COLUMN IF NOT EXISTS nopost BOOLEAN DEFAULT FALSE;
                ALTER TABLE tickets ADD COLUMN IF NOT EXISTS card_kind TEXT DEFAULT NULL;
                ALTER TABLE tickets ADD COLUMN IF NOT EXISTS claim_retry_at TIMESTAMPTZ;
                CREATE INDEX IF NOT EXISTS tickets_claim_retry_idx ON tickets(claim_retry_at)
                    WHERE status='active' AND claim_retry_at IS NOT NULL;
                ALTER TABLE tickets ADD COLUMN IF NOT EXISTS link_msg_id BIGINT DEFAULT NULL;
                ALTER TABLE tickets ADD COLUMN IF NOT EXISTS user_close_offered BOOLEAN DEFAULT FALSE;
                ALTER TABLE pending_rejections ADD COLUMN IF NOT EXISTS card_message_id BIGINT;
                ALTER TABLE pending_rejections ADD COLUMN IF NOT EXISTS card_text TEXT DEFAULT NULL;
            """)

            # Reconcile cards from older versions once. A claim alone used to count as a reply.
            cursor.execute("""
                WITH first_run AS (
                    INSERT INTO settings(key, value) VALUES ('claim_recovery_v1','true')
                    ON CONFLICT (key) DO NOTHING RETURNING key
                )
                UPDATE tickets t SET claim_retry_at = now(),
                    last_actor = CASE WHEN last_actor = 'admin' AND NOT EXISTS (
                        SELECT 1 FROM ticket_messages m WHERE m.ticket_id=t.ticket_id AND m.sender='admin'
                    ) THEN 'user' ELSE last_actor END
                WHERE status='active' AND admin_id IS NOT NULL AND EXISTS (SELECT 1 FROM first_run)
            """)

            if OWNER_ID:
                cursor.execute(
                    "INSERT INTO main_admins (admin_id) VALUES (%s) ON CONFLICT (admin_id) DO NOTHING",
                    (OWNER_ID,)
                )
                cursor.execute(
                    "INSERT INTO admin_agents (admin_id, agent_number) VALUES (%s, 1) ON CONFLICT (admin_id) DO NOTHING",
                    (OWNER_ID,)
                )

            cursor.execute("""
                DELETE FROM ratings
                WHERE user_id IN (SELECT admin_id FROM main_admins)
                   OR user_id IN (SELECT admin_id FROM admin_agents)
                   OR user_id = %s
            """, (OWNER_ID,))

            cursor.execute("DELETE FROM secret_types WHERE name = 'Тропы'")

            cursor.execute("INSERT INTO settings (key, value) VALUES ('shop_channel_url', 'https://t.me/priceToHSecretss') ON CONFLICT (key) DO NOTHING")
            # один раз: убираем прежние платные услуги (предссылки и вынос из ЧС), новые владелец добавляет сам.
            # История оплат (shop_payments) остаётся: в ней названия записаны текстом.
            cursor.execute("SELECT 1 FROM settings WHERE key = 'shop_cleared_brookhaven'")
            if not cursor.fetchone():
                cursor.execute("DELETE FROM shop_services WHERE kind IN ('prelinks', 'bl_remove')")
                cursor.execute("INSERT INTO settings (key, value) VALUES ('shop_cleared_brookhaven', 'true') ON CONFLICT (key) DO NOTHING")


def _db_all(sql: str, params=()):
    def _q():
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute(sql, params)
                return cur.fetchall()
    return asyncio.to_thread(_q)

def _db_one(sql: str, params=()):
    def _q():
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute(sql, params)
                return cur.fetchone()
    return asyncio.to_thread(_q)

def _db_exec(sql: str, params=()):
    def _q():
        with get_db() as conn:
            with conn.cursor() as cur:
                cur.execute(sql, params)
                try:
                    return cur.fetchone()
                except psycopg2.ProgrammingError:
                    return None
    return asyncio.to_thread(_q)
