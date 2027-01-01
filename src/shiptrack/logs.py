"""JSON logs, one object per line, so CloudWatch and local tools can filter them."""

import json
import logging
from datetime import UTC, datetime

from shiptrack.config import LogLevel


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        entry = {
            "time": datetime.fromtimestamp(record.created, UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        if record.exc_info:
            entry["exception"] = self.formatException(record.exc_info)
        return json.dumps(entry)


def configure_logging(level: LogLevel) -> None:
    """Send logs to stderr, leaving stdout for command output."""
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    logging.basicConfig(level=level.value, handlers=[handler], force=True)
    # Spark's Python bridge logs every connection at INFO.
    logging.getLogger("py4j").setLevel(logging.WARNING)
