# Changelog

## v0.1.0 — 2026-12-05

- Pure-Go native framing, authentication, metadata/routing and columnar writes
  for TDengine 3.3.6.0 and 3.4.4.2.
- Prepared insert templates, raw block writes, optional native heartbeats and
  structured supertable/tag-index/table-drop operations.
- Native-only sessions and explicit `ErrSQLRequiresAdapter`; complete SQL and
  schemaless operations through taosadapter, including `database/sql` support.
- Native TMQ data-topic consumer with explicit commits, seek, heartbeat,
  assignment refresh and stale-epoch acknowledgement rejection.
- Optional outgoing LZ4 and experimental SCRAM-SHA-256 authentication for
  SASL-enabled server builds. Stock-image compatibility tests do not establish
  live SCRAM support; RFC vectors and an independent server exchange are tested.
- Dual-version native/WS/CGO compatibility harness and 30-minute release fuzz
  validation. See [acceptance results](docs/milestone-status.md) for scope.
