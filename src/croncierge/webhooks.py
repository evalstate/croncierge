"""Limit webhooks to HTTPS origins that the operator approved."""

from __future__ import annotations

from collections.abc import Iterable
from datetime import timedelta
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from fastmcp_events import WebhookDelivery
from fastmcp_events.webhook_delivery import _Failure
from mcp.shared.exceptions import MCPError
from mcp_types import INVALID_PARAMS

# A host can stay away for this long before its subscription ends.
LEASE = timedelta(days=1)


def _origin(url: str, *, config: bool = False) -> tuple[str, int]:
    parts = urlsplit(url)
    if (
        parts.scheme != "https"
        or not parts.hostname
        or parts.username is not None
        or parts.password is not None
        or parts.fragment
        or "\\" in url
        or not parts.hostname.isascii()
        or parts.port == 0
        or (config and (parts.path not in ("", "/") or parts.query))
    ):
        raise ValueError("Expected an HTTPS origin with no path or credentials.")
    return parts.hostname, parts.port or 443


def encrypted_store(directory: Path, key: str):
    """Keep webhook leases and signing secrets encrypted across restarts."""
    from cryptography.fernet import Fernet
    from key_value.aio.stores.filetree import FileTreeStore
    from key_value.aio.wrappers.encryption import FernetEncryptionWrapper

    directory.mkdir(parents=True, mode=0o700, exist_ok=True)
    return FernetEncryptionWrapper(
        FileTreeStore(data_directory=directory), fernet=Fernet(key)
    )


class AllowedWebhooks(WebhookDelivery):
    """FastMCP's webhooks, sent only to approved origins. Use WebhookDelivery itself to
    let signed-in clients register any public address.

    FastMCP handles the challenge, signing, leases, and retries, blocks private addresses,
    and follows no redirects. The two protected hooks are isolated here for the pinned Events release.
    Check the origin again before connecting, including for previously stored leases.
    """

    def __init__(
        self,
        origins: Iterable[str],
        *,
        max_ttl: timedelta = LEASE,
        **kwargs: Any,
    ):
        self.origins = frozenset(_origin(url, config=True) for url in origins)
        if not self.origins:
            raise ValueError("Configure at least one approved HTTPS webhook origin.")
        super().__init__(max_ttl=max_ttl, **kwargs)

    def _check_target(self, url: str, secret: str) -> None:
        super()._check_target(url, secret)
        try:
            allowed = _origin(url) in self.origins
        except ValueError:
            allowed = False
        if not allowed:
            raise MCPError(INVALID_PARAMS, "Webhook origin is not authorized.")

    async def _pinned_address(self, host: str, port: int) -> str:
        if (host, port) not in self.origins:
            raise _Failure("connection_refused", retry=False)
        return await super()._pinned_address(host, port)
