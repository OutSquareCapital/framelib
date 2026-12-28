from __future__ import annotations

from abc import ABC
from typing import TYPE_CHECKING, TypeIs, override

from pyochain.prelude import Dict, Vec  # pyright: ignore[reportMissingModuleSource]

if TYPE_CHECKING:
    from pathlib import Path

    from ._schema import Schema


class BaseEntry(ABC):
    """A `BaseEntry` represents any class that can be instantiated and used as an attribute in a `Layout`.

    It has a `name` attribute representing its name in the layout.
    """

    _name: str
    __slots__ = ("_name",)  # pyright: ignore[reportUnannotatedClassAttribute, reportIncompatibleUnannotatedOverride]

    @property
    def name(self) -> str:
        """The name of the entry."""
        return self._name

    def __set_name__(self, owner: type, name: str) -> None:
        self._name = name


class Layout[T: BaseEntry](ABC):
    r"""A `Layout` represents a static layout containing multiple `BaseEntry` instances.

    Each entry is of type T, which is typically a subclass of `BaseEntry`.

    The layout can be a `Folder` (containing `File` entries) or a `Database` (containing `Table` entries).
    """

    _entries: Dict[str, T]

    def __init_subclass__(cls) -> None:
        def _is_base_entry(obj: object) -> TypeIs[T]:
            return isinstance(obj, BaseEntry)

        cls._entries = (
            Vec(cls.mro())
            .rev()
            .filter(lambda c: c is not object and hasattr(c, "__dict__"))
            .flat_map(lambda c: c.__dict__.items())
            .filter_star(lambda _, obj: _is_base_entry(obj))  # pyright: ignore[reportAny]
            .collect(Dict)
        )

    @classmethod
    def entries(cls) -> Dict[str, T]:
        """Gets the entries dictionary of the layout.

        Each value is an Entry instance corresponding to the attribute in the layout.

        Returns:
            Dict[str, T]: the entries dictionary of the layout as a pyochain.Dict
        """
        return cls._entries


class Entry(BaseEntry):
    r"""An `Entry` represents any class that can be instantiated and used as an attribute in a `Layout`.

    Args:
        schema (type[Schema]): The schema type associated with the entry.
    """

    _schema: type[Schema]
    __source__: Path
    __slots__ = ("__source__", "_schema")  # pyright: ignore[reportUnannotatedClassAttribute, reportIncompatibleUnannotatedOverride]

    def __init__(self, schema: type[Schema]) -> None:
        self._schema = schema

    def __set_source__(self, source: Path) -> None:  # ruff: ignore[bad-dunder-method-name]
        self.__source__ = source

    @override
    def __repr__(self) -> str:
        return f"{self.__class__.__name__}(\nsource={self.source},\nschema={self._schema}\n)"

    @property
    def schema(self) -> type[Schema]:
        """The schema associated with the entry."""
        return self._schema

    @property
    def source(self) -> Path:
        """The source location of the entry."""
        return self.__source__
