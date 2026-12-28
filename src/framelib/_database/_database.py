from __future__ import annotations

import contextlib
from abc import ABC
from functools import wraps
from pathlib import Path
from typing import TYPE_CHECKING, Self, override

import duckdb
import narwhals as nw
from pyochain.mixins import Fluent
from pyochain.prelude import Set  # pyright: ignore[reportMissingModuleSource]

from .._core import BaseEntry, Layout
from . import qry
from ._table import DuckFrame, Table

if TYPE_CHECKING:
    from collections.abc import Callable
    from types import TracebackType

_DDB = ".ddb"


class DataBase(Layout[Table], BaseEntry, ABC, contextlib.ContextDecorator, Fluent):
    """A DataBase represents a DuckDB database.

    It's a `Schema` of `Table` entries.

    It's itself a `BaseEntry` that can be used as an entry in a `Folder` (thanks to _is_file attribute).

    The connexion to the database is managed via context manager methods (`__enter__` and `__exit__`), or via the `connect` decorator.

    The latter is the recommended, idiomatic way of dealing with database connections in FrameliB.
    """

    _is_connected: bool = False
    _entry_count: int = 0
    _connexion: duckdb.DuckDBPyConnection

    @override
    def __call__[**P, R](self, fn: Callable[P, R]) -> Callable[P, R]:
        """Decorator to ensure database connection context for a method.

        Args:
            fn (Callable[P, R]): The method to wrap.

        Returns:
            Callable[P, R]: The wrapped method with connection context.

        Example:
        ```python
        class MyDatabase(DataBase):
            table1: Table
            table2: Table


        db = MyDatabase()


        @db
        def my_func() -> None:
            db.table1.insert(...)
            db.table2.update(...)


        my_func()
        ```
        """

        @wraps(fn)
        def wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
            with self:
                return fn(*args, **kwargs)

        return wrapper

    def __set_source__(self, source: Path) -> None:  # ruff: ignore[bad-dunder-method-name]
        self.__source__: Path = Path(source, self._name).with_suffix(_DDB)
        return (
            self
            .entries()
            .values()
            .iter()
            .for_each(
                lambda table: table.__set_source__(self.__source__),
            )
        )

    def __enter__(self) -> Self:
        """Enters the context manager, opening the connection to the database.

        Supports reentrant usage: nested `with db:` blocks share the same connection.

        Returns:
            Self: The database instance.
        """
        if self._entry_count == 0:
            self._connexion = duckdb.connect(self.source)
            (
                self
                .entries()
                .values()
                .iter()
                .for_each(lambda table: table.__set_connexion__(self._connexion))
            )
            self._is_connected = True
        self._entry_count += 1

        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None = None,
        exc_value: BaseException | None = None,
        traceback: TracebackType | None = None,
    ) -> None:
        """Exits the context manager, closing the connection only when exiting the outermost block."""
        self._entry_count -= 1
        if self._entry_count == 0:
            self._connexion.close()
            self._is_connected = False

    def __del__(self) -> None:
        with contextlib.suppress(Exception):
            self._connexion.close()

    def connect(self) -> Self:
        """Manually connects to the database.

        Warning:
            It's recommended to use the instance as a function decorator instead of this method.

        Returns:
            Self: The database instance.
        """
        return self.__enter__()

    def close(self) -> Self:
        """Manually closes the connection to the database.

        It is **highly** recommended to call this method after having called `connect()` explicitly.

        Warning:
            It's recommended to use the instance as a function decorator instead of this method.

        Returns:
            Self: The database instance.
        """
        self.__exit__()
        return self

    @property
    def is_connected(self) -> bool:
        """Check if the database is connected.

        Returns:
            bool: True if the database is connected, False otherwise.
        """
        return self._is_connected

    @property
    def connexion(self) -> duckdb.DuckDBPyConnection:
        """The DuckDB connexion."""
        return self._connexion

    def sql(self, sql_query: str) -> DuckFrame:
        """Executes a `SQL` *query* and returns the result.

        Args:
            sql_query (str): The `SQL` *query* to execute.

        Returns:
            DuckFrame: The result of the *query* as a Narwhals `LazyFrame`.
        """
        return nw.from_native(self._connexion.sql(sql_query))

    def show_tables(self) -> DuckFrame:
        """Shows all tables in the database.

        Returns:
            DuckFrame: The tables as a Narwhals LazyFrame.
        """
        return self.sql(qry.SHOW_TABLES)

    def show_schemas(self) -> DuckFrame:
        """Shows all schemas in the database.

        Returns:
            DuckFrame: The schemas as a Narwhals LazyFrame.
        """
        return self.sql(qry.SHOW_SCHEMAS)

    def show_all_constraints(self) -> DuckFrame:
        """Shows all constraints across all tables in the database.

        Returns:
            DuckFrame: The constraints as a Narwhals LazyFrame.
        """
        return self.sql(qry.ALL_CONSTRAINTS)

    def sync_schema(self) -> Self:
        """Drops tables from the database that are not present in the schema.

        Returns:
            Self: The database instance.
        """
        (
            self
            .show_tables()
            .collect()
            .pipe(lambda df: Set(df.get_column("name")))
            .difference(self.entries().keys())
            .iter()
            .for_each(lambda q: self.connexion.execute(qry.drop_if_exists(q)))  # pyright: ignore[reportAny]
        )

        return self

    @property
    def source(self) -> Path:
        """The source `Path` of the database."""
        return self.__source__
