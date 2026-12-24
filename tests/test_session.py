import sqlite3
from datetime import datetime
from http_session_sqlite.store import SQLiteStore
from freezegun import freeze_time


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
