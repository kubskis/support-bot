"""BotHost liveness probe. No application data is served."""
import logging
import os
import time

from aiohttp import web

_health = {"bad_since": None, "reason": "", "alerted": False, "last_ok": None, "last_check": None}
_PROC_START = time.time()
async def handle_health(request):
    """Для внешнего монитора (UptimeRobot и т.п.): 200, пока всё хорошо, 503 при затяжном сбое."""
    now = time.time()
    if _health["bad_since"] is not None and now - _health["bad_since"] >= 120:
        return web.Response(status=503, text="unhealthy")
    # сторож перестал отмечаться (зависла основная петля) — тоже сбой; первые 3 минуты после запуска не считаем
    last = _health.get("last_check")
    if now - _PROC_START > 180 and (last is None or now - last > 300):
        return web.Response(status=503, text="unhealthy: сторож здоровья не отвечает")
    return web.Response(text="ok")

def create_app():
    app = web.Application()
    app.router.add_get("/health", handle_health)
    return app

async def web_server():
    app = create_app()
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    port = int(os.getenv("PORT", 3000))
    site = web.TCPSite(runner, "0.0.0.0", port)
    await site.start()
    logging.info(f"Health-check сервер запущен на порту {port}")
    return runner
