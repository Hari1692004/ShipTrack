import pytest

from shiptrack.config import ConfigError, Environment, LogLevel, load_settings


def test_defaults_are_local() -> None:
    settings = load_settings({})
    assert settings.environment is Environment.LOCAL
    assert settings.data_root == "data"
    assert settings.log_level is LogLevel.INFO


def test_dev_uses_s3_and_drops_trailing_slash() -> None:
    settings = load_settings({"SHIPTRACK_ENV": "dev", "SHIPTRACK_DATA_ROOT": "s3://bucket/"})
    assert settings.data_root == "s3://bucket"


@pytest.mark.parametrize(
    ("env", "message"),
    [
        ({"SHIPTRACK_ENV": "prod"}, "SHIPTRACK_ENV must be one of local, dev"),
        ({"SHIPTRACK_LOG_LEVEL": "LOUD"}, "SHIPTRACK_LOG_LEVEL"),
        ({"SHIPTRACK_ENV": "dev"}, "SHIPTRACK_DATA_ROOT must be set"),
        ({"SHIPTRACK_ENV": "dev", "SHIPTRACK_DATA_ROOT": "data"}, "an s3:// path"),
        ({"SHIPTRACK_DATA_ROOT": "s3://bucket"}, "a local directory"),
    ],
)
def test_invalid_settings_are_rejected(env: dict[str, str], message: str) -> None:
    with pytest.raises(ConfigError, match=message):
        load_settings(env)
