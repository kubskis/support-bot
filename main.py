"""BotHost entry point: python main.py."""
import asyncio
import os

from safe_logging import configure_logging, event


def run():
    configure_logging()
    event("start")
    from aiogram.utils.token import TokenValidationError
    try:
        import database
        from bot_app import main
    except (TokenValidationError, ValueError) as exc:
        if isinstance(exc, TokenValidationError) or not os.getenv("BOT_TOKEN"):
            event("token")
        else:
            event("config")
        raise
    try:
        database.initialize()
        asyncio.run(main())
    except (KeyboardInterrupt, SystemExit):
        pass
    finally:
        if database.db_pool is not None and not database.db_pool.closed:
            database.db_pool.closeall()
    event("stop")


if __name__ == "__main__":
    run()
