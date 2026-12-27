import json
import time
import orjson
import pickle
import pytest
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from freezegun import freeze_time
from http_session import Session
from http_session_sqlite.store import SQLiteStore


class LegacyMarshaller:
    """As those of `cromlech.marshallers`: a class, used without instance.
    """
    @staticmethod
    def dumps(data):
        return json.dumps(data)

    @staticmethod
    def loads(data):
        return json.loads(data)


@pytest.fixture
def connection():
    connection = sqlite3.connect(":memory:")
    yield connection
    connection.close()


def test_store():
    store = SQLiteStore(sqlite3.connect(":memory:"), 300)
    store.set('test', {'this': 'is a session'})
    assert store.get('test') == {'this': 'is a session'}
    assert store.get('nothing') == {}


def test_timeout():
    store = SQLiteStore(sqlite3.connect(":memory:"), 300)

    with freeze_time('2021-10-22 21:00:00'):
        store.set('test', {'this': 'is a session'})
        assert store.get('test') == {'this': 'is a session'}

    with freeze_time('2021-10-22 21:05:01'):
        assert store.get('test') == {}


def test_touch():
    store = SQLiteStore(sqlite3.connect(":memory:"), 300)

    with freeze_time('2021-10-22 21:00:00'):
        store.set('test', {'this': 'is a session'})
        assert store.get('test') == {'this': 'is a session'}

    sessions = list(store)
    assert len(sessions) == 1
    assert sessions[0]['mtime'] == 1634936400

    with freeze_time('2021-10-22 21:04:00'):
        store.touch('test')

    sessions = list(store)
    assert len(sessions) == 1
    assert sessions[0]['mtime'] == 1634936640

    with freeze_time('2021-10-22 21:05:01'):
        assert store.get('test') == {'this': 'is a session'}


def test_flush():
    store = SQLiteStore(sqlite3.connect(":memory:"), 300)

    with freeze_time('2021-10-22 21:00:00'):
        store.set('test', {'this': 'is a session'})

    with freeze_time('2021-10-22 21:01:00'):
        store.set('another test', {'this': 'is another session'})

    with freeze_time('2021-10-22 21:01:30'):
        store.set('foo', {'bar': 'qux'})

    sessions = list(store)
    assert len(sessions) == 3

    with freeze_time('2021-10-22 21:06:01'):
        store.flush_expired_sessions()

    sessions = list(store)
    assert len(sessions) == 1
    assert sessions[0]['sid'] == 'foo'


def test_missing():
    store = SQLiteStore(sqlite3.connect(":memory:"), 300)
    store.set('test', {'this': 'is a session'})
    store.delete('test')
    assert store.get('test') == {}


def test_TTL():
    assert SQLiteStore(sqlite3.connect(":memory:"), 300).TTL == 300


def test_no_TTL():
    store = SQLiteStore(sqlite3.connect(":memory:"), 0)

    with freeze_time('2021-10-22 21:00:00'):
        store.set('test', {'this': 'is a session'})

    with freeze_time('2031-10-22 21:00:00'):
        store.flush_expired_sessions()
        assert store.get('test') == {'this': 'is a session'}
        store.touch('test')
        session, = store
        assert session['mtime'] == 1950469200


def test_TTL_warning(caplog):
    SQLiteStore(sqlite3.connect(":memory:"), 300)
    assert caplog.records == []

    SQLiteStore(sqlite3.connect(":memory:"), 0)
    record, = caplog.records
    assert record.name == 'http_session_sqlite.store'
    assert record.levelname == 'WARNING'
    assert 'SQLiteStore created with TTL=0' in record.getMessage()
    assert 'never expire' in record.getMessage()


def test_expiration_limit(connection):
    store = SQLiteStore(connection, 300)

    with freeze_time('2021-10-22 21:00:00'):
        store.set('test', {'this': 'is a session'})

    with freeze_time('2021-10-22 21:05:00'):
        store.flush_expired_sessions()
        assert store.get('test') == {'this': 'is a session'}

    with freeze_time('2021-10-22 21:05:01'):
        assert store.get('test') == {}

    # The expired session was removed.
    assert list(store) == []


def test_set_overrides(connection):
    store = SQLiteStore(connection, 300)

    with freeze_time('2021-10-22 21:00:00'):
        store.set('test', {'this': 'is a session'})

    with freeze_time('2021-10-22 21:04:00'):
        store.set('test', {'foo': 'bar'})
        assert len(list(store)) == 1

    # Writing the session renews its lifespan.
    with freeze_time('2021-10-22 21:09:00'):
        assert store.get('test') == {'foo': 'bar'}

    with freeze_time('2021-10-22 21:09:01'):
        assert store.get('test') == {}


def test_get_does_not_renew(connection):
    store = SQLiteStore(connection, 300)

    with freeze_time('2021-10-22 21:00:00'):
        store.set('test', {'this': 'is a session'})

    with freeze_time('2021-10-22 21:04:00'):
        assert store.get('test') == {'this': 'is a session'}

    with freeze_time('2021-10-22 21:05:01'):
        assert store.get('test') == {}


def test_touch_expired(connection):
    store = SQLiteStore(connection, 300)

    with freeze_time('2021-10-22 21:00:00'):
        store.set('test', {'this': 'is a session'})

    with freeze_time('2021-10-22 21:05:01'):
        store.touch('test')
        assert store.get('test') == {}


def test_touch_does_not_affect_others(connection):
    store = SQLiteStore(connection, 300)

    with freeze_time('2021-10-22 21:00:00'):
        store.set('test', {'this': 'is a session'})
        store.set('foo', {'bar': 'qux'})

    with freeze_time('2021-10-22 21:04:00'):
        store.touch('test')

    with freeze_time('2021-10-22 21:05:01'):
        assert store.get('test') == {'this': 'is a session'}
        assert store.get('foo') == {}


@pytest.mark.parametrize('method', ['clear', 'delete'])
def test_delete(connection, method):
    store = SQLiteStore(connection, 300)
    store.set('test', {'this': 'is a session'})
    store.set('foo', {'bar': 'qux'})

    getattr(store, method)('test')
    assert store.get('test') == {}
    assert [row['sid'] for row in store] == ['foo']
    assert store.get('foo') == {'bar': 'qux'}


def test_missing_does_not_create(connection):
    store = SQLiteStore(connection, 300)
    store.touch('nothing')
    store.clear('nothing')
    store.delete('nothing')
    assert store.get('nothing') == {}
    assert list(store) == []


def test_failed_set_keeps_the_session(connection):
    store = SQLiteStore(connection, 300)
    store.set('test', {'key': 'value'})

    # A function can't be pickled.
    with pytest.raises(Exception):
        store.set('test', {'key': lambda: None})
    assert store.get('test') == {'key': 'value'}


@pytest.mark.parametrize(
    'marshaller', [json, orjson, pickle, LegacyMarshaller])
def test_marshallers(connection, marshaller):
    store = SQLiteStore(connection, 300, marshaller=marshaller)
    data = {'key': 'été ☀', 'list': [1, None, True], 'dict': {'a': 1.5}}
    store.set('test', data)
    assert store.get('test') == data


def test_pickled_session(connection):
    """The sessions of the previous versions raise an error.
    """
    SQLiteStore(connection, 300, marshaller=pickle).set('test', {'id': 1})
    with pytest.raises(ValueError):
        SQLiteStore(connection, 300).get('test')


def test_marshaller(connection):
    store = SQLiteStore(connection, 300)
    store.set('test', {'id': 1})
    row, = store
    assert json.loads(row['data']) == {'id': 1}
    assert store.get('test') == {'id': 1}


def test_tablename(connection):
    class CustomStore(SQLiteStore):
        tablename = 'custom'

    store = SQLiteStore(connection, 300)
    custom = CustomStore(connection, 300)
    store.set('test', {'id': 1})
    custom.set('test', {'id': 2})
    custom.set('foo', {'id': 3})
    assert store.get('test') == {'id': 1}
    assert custom.get('test') == {'id': 2}
    assert len(list(store)) == 1
    assert len(list(custom)) == 2

    custom.touch('test')
    custom.delete('test')
    assert custom.get('test') == {}
    assert store.get('test') == {'id': 1}


def test_persistence(tmp_path):
    """Every change is committed : it is seen by the other connections and
    survives a restart.
    """
    path = tmp_path / 'sessions.db'

    def run(method, *args):
        connection = sqlite3.connect(path)
        try:
            return getattr(SQLiteStore(connection, 300), method)(*args)
        finally:
            connection.close()

    with freeze_time('2021-10-22 21:00:00'):
        run('set', 'test', {'id': 1})
        run('set', 'foo', {'id': 2})
        run('set', 'bar', {'id': 3})
        assert run('get', 'test') == {'id': 1}

    with freeze_time('2021-10-22 21:04:00'):
        run('touch', 'test')
        run('touch', 'foo')
        run('delete', 'foo')
        assert run('get', 'foo') == {}

    with freeze_time('2021-10-22 21:06:00'):
        run('flush_expired_sessions')
        assert run('get', 'test') == {'id': 1}

    with freeze_time('2021-10-22 21:00:00'):
        assert run('get', 'bar') == {}


def test_session(connection):
    """The store, used through the `Session` of `http_session`.
    """
    store = SQLiteStore(connection, 300)

    with freeze_time('2021-10-22 21:00:00'):
        session = Session('test', store, new=True)
        session['count'] = 1
        session.persist()

    with freeze_time('2021-10-22 21:04:00'):
        session = Session('test', store)
        assert session['count'] == 1
        session.persist()  # Unmodified : the session is touched.

    with freeze_time('2021-10-22 21:08:59'):
        assert Session('test', store)['count'] == 1

    with freeze_time('2021-10-22 21:09:01'):
        assert dict(Session('test', store)) == {}


def test_row_factory(connection):
    """The connection is left untouched, and its settings are ignored.
    """
    store = SQLiteStore(connection, 300)
    assert connection.row_factory is None

    connection.row_factory = lambda cursor, row: 'custom'
    store.set('test', {'this': 'is a session'})
    assert store.get('test') == {'this': 'is a session'}
    assert [row['sid'] for row in store] == ['test']


def test_iter_with_changes(connection):
    store = SQLiteStore(connection, 300)
    for sid in ('a', 'b', 'c'):
        store.set(sid, {'id': sid})
    for row in store:
        store.delete(row['sid'])
    assert list(store) == []


class SpyConnection(sqlite3.Connection):
    """Detects the accesses made by several threads at once.
    """
    active = 0
    overlaps = 0

    def cursor(self, *args, **kwargs):
        return super().cursor(SpyCursor)

    def execute(self, *args):
        return self.cursor().execute(*args)


class SpyCursor(sqlite3.Cursor):

    def _spy(self, method, *args):
        self.connection.active += 1
        self.connection.overlaps += self.connection.active > 1
        time.sleep(0.0005)  # Lets the other threads run.
        try:
            return method(*args)
        finally:
            self.connection.active -= 1

    def execute(self, *args):
        return self._spy(super().execute, *args)

    def fetchone(self):
        return self._spy(super().fetchone)

    def fetchall(self):
        return self._spy(super().fetchall)


def test_threads(tmp_path):
    connection = sqlite3.connect(
        tmp_path / 'sessions.db',
        check_same_thread=False, factory=SpyConnection)
    store = SQLiteStore(connection, 300)

    def visitor(name):
        for count in range(10):
            store.set(name, {'name': name, 'count': count})
            store.touch(name)
            assert store.get(name) == {'name': name, 'count': count}
            assert name in [row['sid'] for row in store]
            store.flush_expired_sessions()
        store.delete(name)
        assert store.get(name) == {}

    with ThreadPoolExecutor(4) as executor:
        list(executor.map(visitor, ('a', 'b', 'c', 'd')))

    assert connection.overlaps == 0
    connection.close()
