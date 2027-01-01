import json
from pathlib import Path

import pytest

from shiptrack.cli import main


def test_config_prints_json(capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["config"], env={}) == 0
    assert json.loads(capsys.readouterr().out)["environment"] == "local"


def test_bad_setting_exits_2_with_a_message(capsys: pytest.CaptureFixture[str]) -> None:
    assert main(["config"], env={"SHIPTRACK_ENV": "prod"}) == 2
    assert "SHIPTRACK_ENV" in capsys.readouterr().err


def test_generate_writes_files_and_prints_counts(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    env = {"SHIPTRACK_DATA_ROOT": tmp_path.as_posix()}
    assert main(["generate", "--start", "2026-01-01"], env=env) == 0
    assert json.loads(capsys.readouterr().out)["rows"]["orders"] == 280
    assert (tmp_path / "raw" / "orders" / "arrival_date=2026-01-01").is_dir()


def test_generate_refuses_s3(capsys: pytest.CaptureFixture[str]) -> None:
    env = {"SHIPTRACK_ENV": "dev", "SHIPTRACK_DATA_ROOT": "s3://bucket"}
    assert main(["generate", "--start", "2026-01-01"], env=env) == 2
    assert "local files only" in capsys.readouterr().err
