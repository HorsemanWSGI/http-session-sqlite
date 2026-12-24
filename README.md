# http-session-sqlite

Implementation of HTTP sessions using sqlite as a backend:

```python
import sqlite3
from http_session_sqlite.store import SQLiteStore

store = SQLiteStore(sqlite3.connect("sessions.db"), 300)
```

The second argument is the lifespan of the sessions, in seconds. With `0`,
the sessions never expire in the store: they stay usable until they are
deleted, and the abandoned ones accumulate. The store logs a warning when it
is created that way.
