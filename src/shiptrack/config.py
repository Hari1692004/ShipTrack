"""Runtime settings, read from environment variables once at the entry point."""

from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from typing import TypeVar

E = TypeVar("E", bound=StrEnum)


class Environment(StrEnum):
    LOCAL = "local"
    DEV = "dev"


class LogLevel(StrEnum):
    DEBUG = "DEBUG"
    INFO = "INFO"
    WARNING = "WARNING"
    ERROR = "ERROR"


class ConfigError(ValueError):
    """A setting is missing or invalid."""


@dataclass(frozen=True, slots=True)
class Settings:
    environment: Environment
    data_root: str
    log_level: LogLevel
    silver_database: str = "shiptrack_silver"
    gold_database: str = "shiptrack_gold"


def load_settings(env: Mapping[str, str]) -> Settings:
    """Build validated settings from a mapping such as ``os.environ``."""
    environment = _choice(env, "SHIPTRACK_ENV", Environment, Environment.LOCAL)
    return Settings(
        environment=environment,
        data_root=_data_root(env, environment),
        log_level=_choice(env, "SHIPTRACK_LOG_LEVEL", LogLevel, LogLevel.INFO),
    )


def _choice(env: Mapping[str, str], name: str, options: type[E], default: E) -> E:
    raw = env.get(name, default.value)
    try:
        return options(raw)
    except ValueError:
        allowed = ", ".join(option.value for option in options)
        raise ConfigError(f"{name} must be one of {allowed}; got {raw!r}") from None


def _data_root(env: Mapping[str, str], environment: Environment) -> str:
    root = env.get("SHIPTRACK_DATA_ROOT", "data" if environment is Environment.LOCAL else "")
    root = root.rstrip("/")
    if not root:
        raise ConfigError("SHIPTRACK_DATA_ROOT must be set to a directory or s3:// path")
    is_s3 = root.startswith("s3://")
    if is_s3 != (environment is Environment.DEV):
        expected = "an s3:// path" if environment is Environment.DEV else "a local directory"
        raise ConfigError(f"SHIPTRACK_DATA_ROOT must be {expected} when env is {environment}")
    return root
