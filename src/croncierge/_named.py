"""What the plugins for channels, clocks, and monitors share: things saved by name."""

from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, ClassVar, TypeVar

from pydantic import BaseModel

from ._creation import creation_tools
from ._details import Details, Status, Summary
from .definitions import MonitorType, Producer
from .monitors import Channel, Clock
from .plugins import Plugin

if TYPE_CHECKING:
    from .server import Croncierge

READS = {"readOnlyHint": True}
DELETES = {"destructiveHint": True, "idempotentHint": True}
Declared = Producer | Channel | Clock
Item = TypeVar("Item", bound=Declared)


class NamedPlugin(Plugin):
    """A built-in plugin where agents create things by name."""

    noun: ClassVar[str]

    def _offers(
        self,
        models: Mapping[str, type[BaseModel]],
        types: Mapping[str, MonitorType[Any]] | None = None,
    ) -> None:
        """Give agents a creation tool for each of these."""
        self._models = dict(models)
        self._types = dict(types or {})
        for tool in creation_tools(self._create, self._models):
            self.add_tool(tool)

    @property
    def _server(self) -> Croncierge:
        if self._broker is None:
            raise RuntimeError(f"Add {self.name!r} to a Croncierge server first.")
        return self._broker.server

    def _add(self, item: Item) -> Item:
        if self._broker is None:
            self._declared += (item,)
        else:
            self._server._attach([(self, item)])
        return item

    async def _create(self, **settings: Any) -> Details:
        return await self._server._create(**settings)

    async def _list(
        self, status: Status | None, limit: int | None = None, offset: int = 0
    ) -> list[Summary]:
        return await self._server._list(self.name, status, limit, offset)

    async def _get(self, name: str) -> Details:
        return await (await self._server._find(self.name, name)).get()

    async def _update(self, name: str, **changes: Any) -> Details:
        return await (await self._server._find(self.name, name)).update(**changes)

    async def _delete(self, name: str) -> bool:
        return await self._server._delete(self.name, name)
