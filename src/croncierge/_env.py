"""The environment variables that plugins and types of monitor say they need."""

import os
from collections.abc import Sequence

from .monitors import MonitorError


def names(env: str | Sequence[str]) -> tuple[str, ...]:
    """Take one name or several."""
    return (env,) if isinstance(env, str) else tuple(env)


def check(owner: str, env: Sequence[str]) -> None:
    """Refuse to start without a variable, and name it. Never show a value."""
    if missing := [name for name in env if not os.environ.get(name)]:
        raise ValueError(
            f"{owner} needs {' and '.join(missing)}. Set "
            f"{'it' if len(missing) == 1 else 'them'} in the environment, "
            "then start the server again."
        )


def read(name: str) -> str:
    """Read a variable during a check, which can run on another machine."""
    if value := os.environ.get(name):
        return value
    raise MonitorError(f"{name} isn't set where this check runs.")
