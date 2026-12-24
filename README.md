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
