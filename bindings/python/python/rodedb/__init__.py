from __future__ import annotations

import asyncio
import os
from typing import Any, Callable, Sequence, TypeVar

from ._native import ConflictError, _NativeRodeDB

__all__ = ["RodeDB", "Tx", "ConflictError"]

T = TypeVar("T")


class Tx:
    """Interactive Serializable Snapshot Isolation (SSI) transaction or shadow overlay."""

    def __init__(self, inner: _NativeRodeDB, tx_id: int) -> None:
        self._inner = inner
        self._tx_id = tx_id
        self._closed = False

    def query(self, sql: str, params: Sequence[Any] | None = None) -> dict[str, Any]:
        if self._closed:
            raise RuntimeError("transaction is closed")
        return self._inner.tx_query(self._tx_id, sql, params)

    def exec(self, sql: str, params: Sequence[Any] | None = None) -> dict[str, Any]:
        return self.query(sql, params)

    def commit(self) -> int:
        if self._closed:
            raise RuntimeError("transaction is closed")
        self._closed = True
        return int(self._inner.tx_commit(self._tx_id))

    def rollback(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._inner.tx_rollback(self._tx_id)

    def __enter__(self) -> Tx:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> bool:
        if exc_type is None:
            if not self._closed:
                self.commit()
        else:
            self.rollback()
        return False


class RodeDB:
    """In-process relational, JSONB, BM25 full-text, and vector embedded database."""

    def __init__(self, inner: _NativeRodeDB) -> None:
        self._inner = inner

    @classmethod
    def open(
        cls,
        dir: str | os.PathLike[str],
        *,
        memory_limit_bytes: int | None = None,
        checkpoint_wal_bytes: int | None = None,
        max_dirty_pages: int | None = None,
        max_group_commit_batch: int | None = None,
    ) -> RodeDB:
        inner = _NativeRodeDB.open(
            os.fspath(dir),
            memory_limit_bytes=memory_limit_bytes,
            checkpoint_wal_bytes=checkpoint_wal_bytes,
            max_dirty_pages=max_dirty_pages,
            max_group_commit_batch=max_group_commit_batch,
        )
        return cls(inner)

    def exec_ddl(self, sql: str) -> None:
        """Execute a SQL DDL script (`CREATE TABLE`, `ALTER TABLE`, `CREATE INDEX`)."""
        self._inner.exec_ddl(sql)

    def query(self, sql: str, params: Sequence[Any] | None = None) -> dict[str, Any]:
        """Run a SQL query or DML statement synchronously (releases the GIL)."""
        return self._inner.query(sql, params)

    def exec(self, sql: str, params: Sequence[Any] | None = None) -> dict[str, Any]:
        """Alias for `query` for DML statements (`INSERT`, `UPDATE`, `DELETE`)."""
        return self.query(sql, params)

    async def query_async(
        self, sql: str, params: Sequence[Any] | None = None
    ) -> dict[str, Any]:
        """Run a SQL query or DML statement asynchronously without blocking the event loop."""
        return await asyncio.to_thread(self._inner.query, sql, params)

    async def exec_async(
        self, sql: str, params: Sequence[Any] | None = None
    ) -> dict[str, Any]:
        """Async alias for `query_async`."""
        return await self.query_async(sql, params)

    def begin(self) -> Tx:
        """Start an interactive SSI transaction."""
        return Tx(self._inner, self._inner.tx_begin(False))

    def begin_shadow(self) -> Tx:
        """Start a write-capable CoW shadow overlay whose writes are never persisted."""
        return Tx(self._inner, self._inner.tx_begin(True))

    def tx(
        self,
        fn: Callable[[Tx], T] | None = None,
        *,
        max_retries: int = 16,
    ) -> Any:
        """Run an interactive SSI transaction.

        - Callback style (`db.tx(lambda tx: ...)`): automatically retries on `ConflictError`.
        - Context-manager style (`with db.tx() as tx:`): commits on clean exit, rolls back on error.
        """
        if fn is None:
            return self.begin()
        for attempt in range(max_retries + 1):
            handle = self.begin()
            try:
                result = fn(handle)
                if not handle._closed:
                    handle.commit()
                return result
            except ConflictError:
                handle.rollback()
                if attempt < max_retries:
                    continue
                raise
            except Exception:
                handle.rollback()
                raise
        raise ConflictError("transaction exceeded max OCC retries")

    def checkpoint(self) -> int:
        """Force a CoW superblock checkpoint and WAL rotation."""
        return int(self._inner.checkpoint())

    def stats(self) -> dict[str, Any]:
        """Return storage engine and SIEVE buffer pool statistics."""
        return self._inner.stats()

    def close(self) -> None:
        """Cleanly checkpoint and close the database."""
        self._inner.close()

    def __enter__(self) -> RodeDB:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> bool:
        self.close()
        return False
