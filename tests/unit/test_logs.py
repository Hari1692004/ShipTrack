import json
import logging

import pytest

from shiptrack.config import LogLevel
from shiptrack.logs import configure_logging


def test_logs_are_json_on_stderr(capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging(LogLevel.INFO)
    logger = logging.getLogger("test")
    logger.debug("hidden")
    try:
        raise ValueError("bad row")
    except ValueError:
        logger.exception("load failed")

    captured = capsys.readouterr()
    entry = json.loads(captured.err)
    assert captured.out == ""
    assert entry["level"] == "ERROR"
    assert entry["message"] == "load failed"
    assert "ValueError: bad row" in entry["exception"]
