"""Russian operator log. Only catalog entries and explicitly allowed fields reach BotHost."""
import logging
import re
import sys
import time
from datetime import datetime, timedelta, timezone

MSK = timezone(timedelta(hours=3))
INFO, WARN, ERROR = logging.INFO, logging.WARNING, logging.ERROR
ROLES = {"actor": "Актёр", "operator": "Оператор", "host": "Ведущий", "creative": "Творческая личность"}
EVENTS = {
    "reserve_on": (WARN, "🟡 PostgreSQL недоступна. Тикеты и анкеты работают на локальной копии. Сохраните папку data."),
    "reserve_ready": (INFO, "✅ Резерв тикетов и анкет готов. При сбое PostgreSQL бот переключится автоматически."),
    "reserve_disk": (ERROR, "🔴 Не удалось открыть или записать резерв. Проверьте место на диске и права на папку data. Не удаляйте её."),
    "reserve_wait": (WARN, "⚠️ Первая копия ещё не создана. Жду PostgreSQL, повторяю каждые 10 секунд."),
    "reserve_conflict": (ERROR, "🔴 Данные изменились в обеих базах. Бот продолжает работать локально. Сохраните папку data и обратитесь к разработчику."),
    "reserve_sync": (ERROR, "🔴 Не удалось перенести изменения. Данные сохранены локально. Бот повторит попытку."),
    "reserve_back": (INFO, "✅ Изменения перенесены в PostgreSQL. Автозакрытие возобновится через сутки."),
    "background": (ERROR, "🔴 Ошибка фоновой задачи. Если она повторится, перезапустите бота и сообщите разработчику время сбоя."),
    "worker_stop": (WARN, "⚠️ Одна из фоновых задач остановилась. Перезапустите бота в BotHost."),
    "emoji": (WARN, "⚠️ Telegram не принял оформление. Бот использует обычные эмодзи."),
    "profile": (ERROR, "🔴 Не удалось проверить профиль Roblox. Повторите проверку позже."),
    "staff_check": (ERROR, "🔴 Не удалось проверить состав команды. Если повторится, проверьте права бота в группе."),
    "username": (WARN, "⚠️ Не удалось прочитать или сохранить имя пользователя. Если повторится, проверьте базу данных."),
    "commands": (WARN, "⚠️ Меню команд Telegram не обновилось. Команды можно вводить вручную."),
    "audit": (WARN, "⚠️ Не удалось сохранить действие администратора. Проверьте базу данных."),
    "subscriptions": (ERROR, "🔴 Не удалось получить список подписок на набор. Проверьте базу данных."),
    "registration": (ERROR, "🔴 Не удалось сохранить данные пользователя. Проверьте базу данных."),
    "card_link": (ERROR, "🔴 Не удалось прочитать или сохранить ссылку на заявку. Проверьте базу данных."),
    "edit_card": (ERROR, "🔴 Не удалось изменить карточку заявки. Проверьте её состояние в чате поддержки."),
    "ticket_staff": (WARN, "⚠️ Команда не получила уведомление о закрытии заявки. Проверьте чат поддержки."),
    "promo": (ERROR, "🔴 Не удалось обработать промокод. Проверьте его состояние в админ-панели."),
    "night": (ERROR, "🔴 Сбой ночного режима. Проверьте права бота на ограничение участников группы."),
    "welcome": (ERROR, "🔴 Не удалось отправить приветствие в исходном виде. Проверьте текст и фото в админ-панели."),
    "gate": (ERROR, "🔴 Не удалось проверить подписку. Если повторится, проверьте доступ бота к каналу."),
    "promo_dm": (WARN, "⚠️ Уведомление о промокоде не доставлено. Пользователь мог заблокировать бота."),
    "promo_worker": (ERROR, "🔴 Не удалось проверить промокоды. Бот повторит проверку сам."),
    "invoice": (ERROR, "🔴 Не удалось выставить счёт Stars. Попробуйте ещё раз позже."),
    "checkout": (ERROR, "🔴 Не удалось проверить заказ перед оплатой. Проверьте состояние заказа."),
    "admins": (ERROR, "🔴 Не удалось получить список администраторов. Проверьте базу данных."),
    "payment_dm": (WARN, "⚠️ Уведомление об оплате не доставлено администратору. Сверьте платежи в Telegram."),
    "bot_name": (WARN, "⚠️ Не удалось получить имя бота в Telegram. Попробуйте ещё раз позже."),
    "pending": (ERROR, "🔴 Не удалось проверить или сохранить статус анкеты. Проверьте очередь заявок и базу данных."),
    "results": (ERROR, "🔴 Не удалось отправить итоги в чат команды. Проверьте права бота в группе."),
    "duplicate": (ERROR, "🔴 Не удалось проверить повторное использование ника Roblox. Проверьте анкету вручную."),
    "application_history": (ERROR, "🔴 Не удалось обновить историю анкет. Сверьте решение в чате команды."),
    "team_log": (ERROR, "🔴 Не удалось записать событие командной группы. Проверьте базу данных."),
    "rich": (WARN, "⚠️ Telegram не принял форматирование таблицы. Бот попробует отправить обычный текст."),
    "invite": (ERROR, "🔴 Не удалось сохранить приглашение в базу. Проверьте вступление кандидата в группу."),
    "applicant": (ERROR, "🔴 Сообщение по анкете не доставлено. Проверьте переписку с кандидатом."),
    "rating": (WARN, "⚠️ Не удалось отправить запрос оценки по заявке."),
    "relay": (ERROR, "🔴 Не удалось передать сообщение в поддержку. Проверьте права бота в группе."),
    "note": (ERROR, "🔴 Не удалось сохранить заметку. Проверьте подключение к базе данных."),
    "broadcast": (ERROR, "🔴 Одно из сообщений рассылки не доставлено. Проверьте итоги рассылки."),
    "reaction": (ERROR, "🔴 Не удалось поставить реакцию. Ответ уже отправлен."),
    "watchdog": (ERROR, "🔴 Не удалось завершить проверку связи. Бот повторит её сам."),
    "notify": (WARN, "⚠️ Служебное уведомление не доставлено. Проверьте, может ли бот писать команде."),
    "heartbeat": (WARN, "⚠️ Нет данных о времени предыдущего запуска. Бот продолжит работу."),
    "stats": (WARN, "⚠️ Не удалось обновить статистику канала. Проверьте доступ юзербота."),
    "widget": (WARN, "⚠️ Не удалось обновить виджет Telegram. Если повторится, сообщите разработчику."),
    "pack": (WARN, "⚠️ Не удалось обновить набор эмодзи. Проверьте настройки эмодзи в боте."),
    "reminder": (ERROR, "🔴 Уведомление по заявке не доставлено. Проверьте ожидающие заявки в чате поддержки."),
    "auto_close": (ERROR, "🔴 Не удалось завершить все действия при автозакрытии. Проверьте статус заявки в чате."),
    "reminders": (ERROR, "🔴 Не удалось проверить ожидающие заявки. Через минуту бот попробует снова."),
    "start": (INFO, "🔄 Бот запускается."),
    "ready": (INFO, "🟢 Бот запущен. Telegram отвечает, приём сообщений работает."),
    "stop": (INFO, "⏹ Бот остановлен."),
    "fatal": (logging.CRITICAL, "🔴 Бот остановился из-за ошибки. Проверьте предыдущие строки и перезапустите его в BotHost."),
    "config": (ERROR, "🔴 Ошибка настроек. Проверьте числовые значения переменных в BotHost, включая ADMIN_ID."),
    "token": (ERROR, "🔴 Токен отсутствует или неверен. Проверьте BOT_TOKEN в BotHost и перезапустите бота."),
    "prepare": (INFO, "✅ Telegram подключён. Проверяю приём сообщений."),
    "connect": (WARN, "⚠️ Telegram не ответил при запуске. Попытка {n} из 6. Бот повторит подключение сам."),
    "webhook": (ERROR, "🔴 Не удалось подготовить приём сообщений. Проверьте подключение к Telegram и настройки бота в BotHost."),
    "poll_error": (WARN, "⚠️ Не удалось получить сообщения Telegram. Бот повторит попытку сам."),
    "conflict": (ERROR, "🔴 Telegram сообщил о конфликте. Проверьте, не запущена ли вторая копия бота с тем же токеном и не включён ли вебхук."),
    "poll_retry": (WARN, "⚠️ Приём сообщений прервался. Бот сам повторит попытку через {n} с."),
    "poll_ok": (INFO, "✅ Приём сообщений Telegram восстановлен."),
    "db_ready": (INFO, "✅ База данных PostgreSQL подключена и готова к работе."),
    "db_retry": (WARN, "⚠️ База данных не отвечает. Попытка {n} из 30. Повтор через 10 с."),
    "db_failed": (ERROR, "🔴 Не удалось подключиться к базе. Проверьте доступность PostgreSQL и настройки подключения в BotHost."),
    "db_schema": (ERROR, "🔴 Не удалось подготовить таблицы. Проверьте права базы данных на создание и изменение таблиц."),
    "db_down": (WARN, "⚠️ База данных не отвечает. Бот повторит проверку автоматически."),
    "tg_down": (WARN, "⚠️ Telegram не отвечает на проверку. Бот проверит связь снова."),
    "db_long": (ERROR, "🔴 База данных недоступна уже 5 минут. Проверьте состояние PostgreSQL в панели хостинга."),
    "tg_long": (ERROR, "🔴 Telegram не отвечает уже 5 минут. Проверьте связь с Telegram на хостинге."),
    "healthy": (INFO, "✅ Telegram и база данных снова отвечают. Сбой длился примерно {n} с."),
    "userbot_on": (INFO, "✅ Юзербот подключён — {account}"),
    "userbot_off": (INFO, "ℹ️ Юзербот не настроен. Если он нужен, проверьте TELEGRAM_API_ID, TELEGRAM_API_HASH и USER_SESSION_STRING."),
    "session": (ERROR, "🔴 Юзербот не авторизован. Обновите USER_SESSION_STRING в BotHost и перезапустите бота."),
    "userbot_down": (WARN, "⚠️ Юзербот не отвечает. Бот попробует подключиться снова."),
    "userbot_ok": (INFO, "✅ Связь с юзерботом восстановлена — {account}"),
    "userbot_slow": (WARN, "⚠️ Telegram ответил юзерботу с задержкой. Запрос выполнен."),
    "limit": (WARN, "⏳ Telegram ограничил частоту запросов. Юзербот подождёт {n} с."),
    "maintenance": (WARN, "🛠 Включён технический перерыв. Для открытия доступа выключите его в админ-панели."),
    "public": (INFO, "✅ Технический перерыв завершён."),
    "punish": (ERROR, "🔴 Команды бана и мута не подключились. Проверьте файлы обновления и перезапустите бота."),
    "raid": (ERROR, "🔴 Антирейд не запустился. Проверьте обновление и доступ к базе данных."),
    "worker": (WARN, "⚠️ Ошибка фоновой задачи. Бот сам перезапустит её через {n} с."),
    "new": (INFO, "📩 Получена заявка №{n}."),
    "take": (INFO, "🟢 Заявка №{n} взята в работу."),
    "closed": (INFO, "🔒 Заявка №{n} закрыта."),
    "rejected": (INFO, "🔒 Заявка №{n} отклонена."),
    "expired": (INFO, "🕒 Заявка №{n} закрыта автоматически после 24 часов ожидания ответа пользователя."),
    "partial": (WARN, "⚠️ Не все данные заявки №{n} доставлены. Бот попробует отправить текст отдельно."),
    "deferred": (ERROR, "⚠️ Карточка заявки №{n} не обновилась. Бот повторит попытку сам."),
    "restored": (INFO, "✅ Карточка заявки №{n} восстановлена."),
    "old_button": (ERROR, "⚠️ Telegram не подтвердил нажатие. Заявка №{n} принята, бот обновляет карточку."),
    "archive": (WARN, "⚠️ Сообщение заявки №{n} не записано в архив. Проверьте базу данных, если ошибка повторяется."),
    "ticket_notify": (WARN, "⚠️ Уведомление по заявке №{n} не доставлено. Проверьте заявку в чате поддержки."),
    "application": (INFO, "📝 Анкета «{role}» отправлена на проверку."),
    "form_saved": (INFO, "✅ Опубликованы вопросы набора «{role}»."),
    "application_error": (ERROR, "🔴 Анкета «{role}» не доставлена. Проверьте права бота на отправку сообщений и вложений в чат поддержки."),
    "roblox": (WARN, "⚠️ Roblox не ответил. Ник кандидата остался без проверки."),
    "network": (WARN, "⚠️ Не удалось выполнить запрос к Telegram. Если действие не завершилось, повторите его."),
    "update": (ERROR, "🔴 Бот не смог обработать одно действие. Если ошибка повторится, сообщите разработчику время сбоя."),
    "payment": (ERROR, "🔴 Платёж не записан в базу. Сверьте поступления Stars с заказами до повторной оплаты."),
    "subscription": (WARN, "⚠️ Проверка подписки недоступна. Проверьте права бота в канале."),
}
_LOG = logging.getLogger("support.events")


def event(key, *, number=None, role=None, userbot_username=None):
    level, _ = EVENTS[key]
    extra = {"event_number": number, "event_role": role}
    if key in ("userbot_on", "userbot_ok") and type(userbot_username) is str:
        if re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,31}", userbot_username):
            extra["userbot_username"] = userbot_username
    _LOG.log(level, key, extra=extra, stacklevel=2)


# Legacy and dependency messages may contain user input, URLs or SQL values.
# Derive the description from the failing operation, never from its message.
TOPICS = {
    "ticket": "работа с заявкой", "recruit": "обработка набора", "app_": "обработка анкеты",
    "team": "управление командой", "promo": "промокоды", "shop": "магазин",
    "payment": "платежи", "checkout": "оплата", "donat": "донаты", "stars": "оплата Stars",
    "userbot": "подключение юзербота", "health": "проверка работы бота",
    "emoji": "оформление эмодзи", "pack": "загрузка эмодзи", "channel": "статистика канала",
    "subscription": "проверка подписки", "night": "ночной режим", "reminder": "напоминания",
    "welcome": "приветствие", "register": "регистрация пользователя", "commands": "меню команд",
    "notify": "отправка уведомлений", "staff": "связь с командой", "admin": "администрирование",
    "antiraid": "антирейд", "roblox": "проверка Roblox", "formatting": "оформление сообщений",
    "username": "проверка имени пользователя", "telethon": "связь юзербота с Telegram",
    "aiogram": "обмен сообщениями с Telegram", "alog": "журнал действий",
}


def description(record):
    if record.name == _LOG.name and type(record.msg) is str and record.msg in EVENTS:
        n = getattr(record, "event_number", None)
        role = getattr(record, "event_role", None)
        username = getattr(record, "userbot_username", None)
        return EVENTS[record.msg][1].format(
            account=f"@{username}" if username else "юзернейм не указан",
            n=n if type(n) is int and n >= 0 else "?",
            role=ROLES.get(role, "Набор") if type(role) is str else "Набор",
        )
    source = f"{record.name} {record.module} {record.funcName}".lower()
    topic = next((v for k, v in TOPICS.items() if k in source), "выполнение задачи")
    if record.levelno < WARN:
        return "ℹ️ Служебное событие."
    prefix = "🔴 Ошибка" if record.levelno >= ERROR else "⚠️ Предупреждение"
    text = f"{prefix} — {topic}. Если повторится, сообщите разработчику время и номер строки {record.lineno}."
    if record.exc_info and record.exc_info[0]:
        kind = record.exc_info[0]
        if kind in (ValueError, TypeError, TimeoutError, RuntimeError, KeyError, OSError):
            text += f" ({kind.__name__})"
    return text


class DiagnosticFormatter(logging.Formatter):
    def format(self, record):
        stamp = datetime.fromtimestamp(record.created, MSK).strftime("%d.%m.%Y %H:%M:%S")
        return f"{stamp} МСК  {description(record)}"


class QuietFilter(logging.Filter):
    def __init__(self):
        super().__init__()
        self.last = {}

    def filter(self, record):
        if record.name != _LOG.name:
            if record.levelno < WARN:
                return False
            if record.name == "aiogram.dispatcher" and isinstance(record.msg, str) and record.msg.startswith(
                ("Failed to fetch updates", "Sleep for ", "Received %s signal")
            ):
                return False  # reported by the session or shutdown handler
        if record.levelno < WARN:
            return True
        # No raw messages in the throttle cache. Different tickets stay separate.
        key = description(record)
        now = time.monotonic()
        if now - self.last.get(key, float("-inf")) < 60:
            return False
        if len(self.last) >= 512:
            self.last = {k: v for k, v in self.last.items() if now - v < 60}
            if len(self.last) >= 512:
                self.last.clear()
        self.last[key] = now
        return True


def configure_logging():
    handler = logging.StreamHandler()
    handler.setFormatter(DiagnosticFormatter())
    handler.addFilter(QuietFilter())
    logging.basicConfig(level=INFO, handlers=[handler], force=True)
    logging.captureWarnings(True)

    def report(kind, value, traceback):
        event("fatal")

    sys.excepthook = report
