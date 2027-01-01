import json

import pytest

from shiptrack.cli import main


def test_config_prints_json(capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["config"], env={}) == 0
    assert json.loads(capsys.readouterr().out)["environment"] == "local"


def test_bad_setting_exits_2_with_a_message(capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["config"], env={"SHIPTRACK_ENV": "prod"}) == 2
    assert "SHIPTRACK_ENV" in capsys.readouterr().err
