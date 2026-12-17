"""Keep diagnostics without writing Telegram payloads or exception messages."""
import logging
import sys


class DiagnosticFormatter(logging.Formatter):
    def format(self, record):
        # Untrusted values can already be embedded in f-strings, SQL errors,
        # request URLs and traceback source lines. Only emit code metadata.
        error = ""
        if record.exc_info and record.exc_info[0]:
            error = " " + record.exc_info[0].__name__
        return (f"{self.formatTime(record)} {record.levelname} "
                f"{record.module}.{record.funcName}:{record.lineno}{error}")


def configure_logging():
    handler = logging.StreamHandler()
    handler.setFormatter(DiagnosticFormatter())
    logging.basicConfig(level=logging.INFO, handlers=[handler], force=True)
    logging.captureWarnings(True)

    def report(kind, value, traceback):
        logging.critical("Uncaught exception", exc_info=(kind, value, traceback))

    sys.excepthook = report
