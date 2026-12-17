"""BotHost entry point: python main.py."""
import asyncio
import logging

import database
from safe_logging import configure_logging


def run():
    configure_logging()
    from bot_app import main
    try:
        database.initialize()
        asyncio.run(main())
    except (KeyboardInterrupt, SystemExit):
        logging.info("Shutdown")
    finally:
        if database.db_pool is not None and not database.db_pool.closed:
            database.db_pool.closeall()


if __name__ == "__main__":
    run()
