import logging
import time
import typing as t
from http_session.meta import Store, SessionData
from cromlech.marshallers import (  # type: ignore[import-untyped]
    Marshaller, PickleMarshaller)
from sqlite3 import Connection, Cursor, Row
from threading import RLock


logger = logging.getLogger(__name__)


table_statement = """CREATE TABLE IF NOT EXISTS {0}(
    sid VARCHAR(256),
    mtime INT,
    data BLOB,
    primary key (sid)
);"""


class SQLiteStore(Store):
    """SQLite-based HTTP sessions store.

    The connection should be dedicated to the store : every change is
    committed at once, and only the accesses of the store are protected
    against the concurrent threads.
    """
    tablename: str = 'sessions'

    def __init__(self,
                 connection: Connection,
                 TTL: int,
                 marshaller: t.Type[Marshaller] = PickleMarshaller) -> None:
        if not TTL:
            logger.warning(
                '%s created with TTL=%r: the sessions will never expire in '
                'the store. They stay usable until they are deleted, and '
                'the abandoned ones accumulate.', type(self).__name__, TTL)
        with connection:
            connection.execute(table_statement.format(self.tablename))
        self.connection = connection
        self._lock = RLock()
        self.TTL: int = TTL  # timedelta in seconds. 0 : no expiration.
        self.marshaller = marshaller

    def __iter__(self) -> t.Iterator[Row]:
        """Override to add a prefix or a namespace, if needed.
        """
        with self._lock:
            children = self._execute(
                f'select * from {self.tablename}').fetchall()
        yield from children

    def _execute(self, query: str, params: t.Tuple[t.Any, ...] = ()) -> Cursor:
        # The connection itself is left untouched.
        cursor = self.connection.cursor()
        cursor.row_factory = Row
        return cursor.execute(query, params)

    def delete_one(self, sid: str) -> None:
        with self._lock, self.connection:
            self.connection.execute(
                f"DELETE FROM {self.tablename} WHERE sid=?;", (sid,))

    def get(self, sid: str) -> SessionData:
        with self._lock:
            found = self._execute(
                f'select * from {self.tablename} WHERE sid=?',
                (sid,)
            ).fetchone()
            if not found:
                return {}
            if self.TTL and found['mtime'] + self.TTL < time.time():
                self.delete_one(sid)
                return {}
        session: SessionData = self.marshaller.loads(found["data"])
        return session

    def set(self, sid: str, session: SessionData) -> None:
        sdata = self.marshaller.dumps(session)
        epoch = time.time()
        with self._lock, self.connection:
            self.connection.execute(
                f"INSERT INTO {self.tablename} (sid, mtime, data) "
                "VALUES(?, ?, ?) ON CONFLICT(sid) DO UPDATE SET "
                "mtime = ?, data=?;", (sid, epoch, sdata, epoch, sdata)
            )

    def touch(self, sid: str) -> None:
        epoch = time.time()
        concerned = epoch - self.TTL if self.TTL else 0
        with self._lock, self.connection:
            self.connection.execute(
                f"UPDATE {self.tablename} SET mtime = ? "
                "WHERE mtime > ? AND sid = ?", (epoch, concerned, sid)
            )

    def clear(self, sid: str) -> None:
        self.delete_one(sid)

    delete = clear

    def flush_expired_sessions(self) -> None:
        if not self.TTL:
            return  # The sessions never expire.
        concerned = time.time() - self.TTL
        with self._lock, self.connection:
            self.connection.execute(
                f"DELETE FROM {self.tablename} WHERE mtime < ? ;",
                (concerned,)
            )
