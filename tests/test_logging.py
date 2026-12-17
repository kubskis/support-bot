import ast
import io
import logging
import os
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import AsyncMock, patch

from aiogram.methods import GetUpdates, GetMe
from aiogram.exceptions import TelegramConflictError

from safe_logging import DiagnosticFormatter, QuietFilter, EVENTS, event


class TestLogs(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.stream = io.StringIO()
        handler = logging.StreamHandler(self.stream)
        handler.setFormatter(DiagnosticFormatter())
        handler.addFilter(QuietFilter())
        self.handler = handler
        root = logging.getLogger()
        self.enterContext(patch.object(root, "handlers", [handler]))
        old = root.level
        self.addCleanup(root.setLevel, old)
        root.setLevel(logging.INFO)

    def test_operator_messages_and_time(self):
        record = logging.LogRecord("support.events", 20, "private", 19, "take", (), None)
        record.created = datetime(2026, 12, 17, 22, 23, tzinfo=timezone.utc).timestamp()
        record.event_number = 152
        self.handler.handle(record)
        event("application", role="operator")
        text = self.stream.getvalue()
        self.assertIn("18.12.2026 01:23:00 МСК", text)
        self.assertIn("№152 взята в работу", text)
        self.assertIn("Оператор", text)
        self.assertNotIn("support.events", text)

    def test_userbot_username_only_in_connection_events(self):
        event("userbot_on", userbot_username="Example_123")
        event("userbot_ok", userbot_username="Example_123")
        event("ready", userbot_username="HiddenName")
        event("userbot_on")
        event("userbot_on", userbot_username="name\nprivate")
        logs = self.stream.getvalue()
        self.assertEqual(logs.count("@Example_123"), 2)
        self.assertEqual(logs.count("юзернейм не указан"), 2)
        self.assertNotIn("HiddenName", logs)
        self.assertNotIn("private", logs)

    def test_privacy(self):
        secret = "@private_Name 123456789 postgresql://private:password@host/database"
        try:
            raise RuntimeError(secret)
        except RuntimeError:
            logging.exception("request %s", secret)
        event("application", role=secret)
        event("new", number=secret)
        logging.getLogger("support.events").error(secret)
        logs = self.stream.getvalue()
        for part in ("@private", "123456789", "password", "Traceback", "postgresql://"):
            self.assertNotIn(part, logs)
        self.assertIn("Ошибка", logs)

    def test_noise_suppressed_only(self):
        logging.getLogger("telethon.client.updates").info("Got difference for channel %d updates", 123)
        logging.getLogger("aiogram.event").info("Update id=%s is handled", 987)
        logging.getLogger("aiogram.dispatcher").warning("Sleep for %f seconds and try again...", 1.0)
        self.assertEqual(self.stream.getvalue(), "")
        logging.getLogger("telethon").warning("sensitive data")
        self.assertIn("Предупреждение", self.stream.getvalue())

    def test_throttle_per_ticket(self):
        with patch("safe_logging.time.monotonic", side_effect=[0, 5, 6, 61]):
            for n in [15, 15, 16, 15]:
                event("deferred", number=n)
        lines = self.stream.getvalue()
        self.assertEqual(lines.count("№15"), 2)
        self.assertEqual(lines.count("№16"), 1)

    def test_catalog(self):
        for path in Path(".").glob("*.py"):
            for node in ast.walk(ast.parse(path.read_text())):
                if not isinstance(node, ast.Call) or not isinstance(node.func, ast.Name):
                    continue
                if node.func.id not in ("event", "log_event"):
                    continue
                for literal in ast.walk(node.args[0]):
                    if isinstance(literal, ast.Constant) and isinstance(literal.value, str):
                        if literal.value not in ("Telegram", "USER_SESSION_STRING", "rejected"):
                            self.assertIn(literal.value, EVENTS, (path, node.lineno))

    async def test_polling_retry_and_recovery(self):
        with patch.dict(os.environ, BOT_TOKEN="12345:test", USER_SESSION_STRING=""):
            from bot_app import RetrySession
        session = RetrySession()
        req = GetUpdates()
        session._request = AsyncMock(side_effect=[True, [], [], OSError("private"), OSError("private"), [],
                                                  TelegramConflictError(method=req, message="private")])
        await session.make_request(None, GetMe())
        self.assertNotIn("Бот запущен", self.stream.getvalue())
        for _ in range(2):
            await session.make_request(None, req)
        for _ in range(2):
            with self.assertRaises(OSError):
                await session.make_request(None, req)
        await session.make_request(None, req)
        with self.assertRaises(TelegramConflictError):
            await session.make_request(None, req)
        await session.close()
        logs = self.stream.getvalue()
        self.assertEqual(logs.count("Бот запущен"), 1)
        self.assertEqual(logs.count("повторит попытку сам"), 1)
        self.assertIn("восстановлен", logs)
        self.assertIn("вторая копия", logs)
        self.assertNotIn("private", logs)
