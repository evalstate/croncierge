"""Operator-enabled, potentially billable X API v2 user timeline reads."""

import logging
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Annotated
from urllib.parse import urlencode

from pydantic import (
    AfterValidator,
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    SecretStr,
    TypeAdapter,
)

from . import _env
from ._http import PublicMonitor, client, snapshot
from .catalog import Interval, interval_seconds
from .definitions import MonitorType
from .monitors import Batch

TOKEN = "X_BEARER_TOKEN"
_API = "https://api.x.com/2/users"
logger = logging.getLogger(__name__)
_ID = Annotated[str, Field(pattern=r"^[1-9][0-9]{0,18}$")]
_Username = Annotated[
    str,
    Field(pattern=r"^[a-zA-Z0-9_]{1,20}$", description="X username without @."),
    AfterValidator(str.lower),
]


class XConfig(BaseModel):
    """Follow a public X account, including replies and reposts. X API reads can cost money.
    The first check silently pins the account ID. Later handle changes do not retarget it.
    """

    model_config = ConfigDict(extra="forbid")
    username: _Username
    every: Interval = "15m"


class XPost(BaseModel):
    """A post by the account originally identified by username. No post text."""

    id: _ID
    username: _Username
    url: str
    created_at: AwareDatetime


class _Cursor(BaseModel):
    user_id: _ID
    since_id: _ID | None
    blocked_at: int = 0


class _Account(BaseModel):
    id: _ID
    username: _Username


class _Lookup(BaseModel):
    data: _Account
    errors: list = Field(default_factory=list, max_length=0)


class _Post(BaseModel):
    id: _ID
    author_id: _ID
    created_at: AwareDatetime


class _Meta(BaseModel):
    result_count: int = Field(strict=True, ge=0, le=100)
    next_token: str | None = Field(default=None, min_length=1, max_length=2048)
    newest_id: _ID | None = None


class _Page(BaseModel):
    data: list[_Post] = Field(default_factory=list, max_length=100)
    errors: list = Field(default_factory=list, max_length=0)
    meta: _Meta


@dataclass(frozen=True)
class _Timeline(PublicMonitor):
    username: str = field(kw_only=True)
    token: SecretStr | None = field(kw_only=True, repr=False)
    max_pages: int = field(kw_only=True)

    async def poll(self, cursor: str | None) -> Batch | None:
        position = _Cursor.model_validate_json(cursor) if cursor is not None else None
        if position and position.blocked_at >= self.max_pages:
            raise ValueError(
                "X polling stopped. Increase max_pages or create a new baseline."
            )
        token = self.token or _token(_env.read(TOKEN))
        async with client() as http:
            http.headers["Authorization"] = f"Bearer {token.get_secret_value()}"
            if position is None:
                lookup = await snapshot(
                    http, f"{_API}/by/username/{self.username}", None
                )
                assert lookup is not None
                account = _Lookup.model_validate_json(lookup[0]).data
                if account.username != self.username:
                    raise ValueError("X returned an unexpected username.")
                position = _Cursor(user_id=account.id, since_id=None)

            params = {
                "post.fields": "author_id,created_at",
                "max_results": "5" if cursor is None else "100",
            }
            if position.since_id:
                params["since_id"] = position.since_id
            posts: dict[str, _Post] = {}
            tokens = set()
            for _ in range(self.max_pages):
                url = f"{_API}/{position.user_id}/tweets?{urlencode(params)}"
                result = await snapshot(http, url, None)
                assert result is not None
                page = _Page.model_validate_json(result[0])
                if page.meta.result_count != len(page.data):
                    raise ValueError("X returned an incomplete timeline.")
                if page.meta.newest_id and page.meta.newest_id != max(
                    (post.id for post in page.data), key=int, default=None
                ):
                    raise ValueError("X returned an inconsistent newest post.")
                for post in page.data:
                    if post.author_id != position.user_id:
                        raise ValueError("X returned an unexpected author.")
                    if int(post.id) > int(position.since_id or 0):
                        posts[post.id] = post
                following = page.meta.next_token
                if following is None:
                    break
                if following in tokens or not page.data:
                    raise ValueError("X returned an invalid pagination sequence.")
                if cursor is None:
                    # Reverse chronological. Older baseline pages are unnecessary.
                    break
                tokens.add(following)
                params["pagination_token"] = following
            else:
                # Persist a stop without moving since_id or publishing a partial page.
                logger.warning(
                    "X reads for @%s stopped after %d pages. Raise max_pages "
                    "or recreate the monitor to discard the backlog.",
                    self.username,
                    self.max_pages,
                )
                position.blocked_at = self.max_pages
                return Batch(position.model_dump_json())

        if not posts and cursor is not None and not position.blocked_at:
            return None
        position.blocked_at = 0
        position.since_id = max(posts, key=int, default=position.since_id)
        events = {}
        if cursor is not None:
            for key in sorted(posts, key=int):
                events[key] = XPost(
                    id=key,
                    username=self.username,
                    url=f"https://x.com/i/status/{key}",
                    created_at=posts[key].created_at,
                )
        return Batch(position.model_dump_json(), events)


def x_monitor_type(
    *,
    bearer_token: str | None = None,
    allowed_accounts: Iterable[str] | None = None,
    max_pages: int = 5,
) -> MonitorType[XConfig]:
    """Follow X accounts. X charges the owner of the token for reads.

    The token is X_BEARER_TOKEN in the environment unless bearer_token has one. Omit
    allowed_accounts to allow every account. If a check would read more than max_pages,
    paid reads stop until max_pages increases or the monitor is recreated.
    """
    if bearer_token is not None:
        _token(bearer_token)
    if type(max_pages) is not int or not 1 <= max_pages <= 32:
        raise ValueError("Choose 1 to 32 timeline pages per check.")
    if isinstance(allowed_accounts, str):
        raise TypeError("Supply a collection of X usernames.")
    validate = TypeAdapter(_Username).validate_python
    allowed = (
        None
        if allowed_accounts is None
        else {validate(name) for name in allowed_accounts}
    )

    def build(config: XConfig) -> _Timeline:
        if allowed is not None and config.username not in allowed:
            raise ValueError("This X account is not enabled by the operator.")
        return _Timeline(
            "x.post",
            username=config.username,
            every=interval_seconds(config.every),
            model=XPost,
            token=_token(bearer_token) if bearer_token else None,
            max_pages=max_pages,
        )

    env = () if bearer_token else TOKEN
    return MonitorType("x", XConfig, build, cadence_field="every", env=env)


def _token(value: str) -> SecretStr:
    if not value or not value.isascii() or not value.isprintable() or " " in value:
        raise ValueError("Provide an X API bearer token.")
    return SecretStr(value)
