import logging
import time
import typing as t
from http_session.meta import Store, SessionData
from cromlech.marshallers import (  # type: ignore[import-untyped]
    Marshaller, PickleMarshaller)
from sqlite3 import Connection, Row


logger = logging.getLogger(__name__)


table_statement = """CREATE TABLE IF NOT EXISTS {0}(
    sid VARCHAR(256),
    mtime INT,
    data BLOB,
    primary key (sid)
);"""


class SQLiteStore(Store):
    """SQLite-based HTTP sessions store.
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
        connection.row_factory = Row
        self.connection = connection
        self.TTL: int = TTL  # timedelta in seconds. 0 : no expiration.
        self.marshaller = marshaller

    def __iter__(self) -> t.Iterator[Row]:
        """Override to add a prefix or a namespace, if needed.
        """
        cursor = self.connection.cursor()
        for child in cursor.execute(f'select * from {self.tablename}'):
            yield child

    def delete_one(self, sid: str) -> None:
        with self.connection:
            self.connection.execute(
                f"DELETE FROM {self.tablename} WHERE sid=?;", (sid,))

    def get(self, sid: str) -> SessionData:
        cursor = self.connection.cursor()
        found = cursor.execute(
            f'select * from {self.tablename} WHERE sid=?',
            (sid,)
        ).fetchone()
        if found:
            epoch = time.time()
            if not self.TTL or found['mtime'] + self.TTL >= epoch:
                session: SessionData = self.marshaller.loads(found["data"])
                return session
            self.delete_one(sid)
        return {}

    def set(self, sid: str, session: SessionData) -> None:
        epoch = time.time()
        with self.connection:
            sdata = self.marshaller.dumps(session)
            self.connection.execute(
                f"INSERT INTO {self.tablename} (sid, mtime, data) "
                "VALUES(?, ?, ?) ON CONFLICT(sid) DO UPDATE SET "
                "mtime = ?, data=?;", (sid, epoch, sdata, epoch, sdata)
            )

    def touch(self, sid: str) -> None:
        epoch = time.time()
        concerned = epoch - self.TTL if self.TTL else 0
        with self.connection:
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
        with self.connection:
            self.connection.execute(
                f"DELETE FROM {self.tablename} WHERE mtime < ? ;",
                (concerned,)
            )
