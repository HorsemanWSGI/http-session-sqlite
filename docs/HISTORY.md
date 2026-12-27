## Changelog

### 0.2 (2026-12-27)

- **Breaking change**: the sessions are now written in JSON instead of
  `pickle`. The existing ones can't be read anymore, and raise an error:
  empty the table of the sessions when upgrading.
- **Breaking change**: with JSON, the tuples are read back as lists, the keys
  that are integers as strings, and the `datetime` and `UUID` values are
  refused. `marshaller=pickle` keeps the previous behavior.
- `marshaller` accepts anything with `dumps` and `loads`, such as the modules
  `json`, `orjson` (recommended) and `pickle`. The marshallers of
  `cromlech.marshallers` still work, but it is no longer a dependency.
- Requires `http_session` 0.5 or newer.

### 0.1 (2026-12-24)

- Fork-evolution of `cromlech.sessions.file`
- The store can be shared by several threads, given its own connection.
