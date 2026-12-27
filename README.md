# http-session-sqlite

Implementation of HTTP sessions using sqlite as a backend:

```python
import sqlite3
from http_session_sqlite.store import SQLiteStore

connection = sqlite3.connect("sessions.db", check_same_thread=False)
store = SQLiteStore(connection, 300)
```

Give the store its own connection, not used by the application nor by another
store. Every change is committed at once, so a transaction pending on a shared
connection would be committed too.

`check_same_thread=False` is needed with a multi-threaded server: by default,
SQLite refuses the connection to the other threads. The store protects its own
accesses with a lock.

The second argument is the lifespan of the sessions, in seconds. With `0`,
the sessions never expire in the store: they stay usable until they are
deleted, and the abandoned ones accumulate. The store logs a warning when it
is created that way.

## Format of the sessions

The sessions are written in JSON. The `marshaller` argument changes it: it
takes anything with `dumps` and `loads`, such as the modules `orjson` and
`pickle`. `orjson` is recommended, being the fastest:

```python
import orjson

store = SQLiteStore(connection, 300, marshaller=orjson)
```

- The tuples are read back as lists.
- `json` turns the keys that are integers into strings. `orjson` refuses them.
- `json` refuses the `datetime` and `UUID` values. `orjson` accepts them, but
  they are read back as strings: `datetime.fromisoformat` restores the former.
- `pickle` keeps all the types, but reading it can run code: whoever can write
  in the storage would control the application.

### Upgrading from 0.1

The sessions used to be written with `pickle`. They can't be read as JSON, and
raise an error. Empty the table of the sessions when upgrading, or pass
`marshaller=pickle` to keep them.
