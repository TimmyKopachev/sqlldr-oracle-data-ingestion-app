# Bond assets and holdings

Run `mvn spring-boot:run` from the repository root with Java 21, Maven,
an Oracle schema and `sqlldr` on PATH. Set `ORACLE_USERNAME` and `ORACLE_PASSWORD`.
The default `ORACLE_JDBC_URL` is `jdbc:oracle:thin:@//localhost:1521/FREEPDB1`.

Camel polls `data/upstream/feeds` once a minute. Use an eight-digit date and a
lowercase feed type. The control files live in `data/upstream/oracle-ctl-scripts`.

| Example filename | Control file | Oracle table |
| --- | --- | --- |
| `20261221_assets.csv` | `ASSETS.ctl` | `ASSETS` |
| `20261221_holdings.csv` | `HOLDINGS.ctl` | `HOLDINGS` |

The route sets `fileName`, `type` and `date` headers. Camel binds them to
`UpstreamFeedService.ingest` as two strings and a `LocalDate`. The service
selects the loader by type and uses the date to check for matching assets.

For the same date, assets run first. A pending or failed assets file blocks
holdings. Standalone holdings can reference assets already in Oracle.

Exit code 0 moves the file to `.processed`. A nonzero exit, exception or timeout
moves it to `.failed`. The service logs failures through SLF4J. The default
timeout is five minutes per file. Override it with `INGESTION_TIMEOUT` (for
example, `90s`). Set `FEED_DIRECTORY` and `CONTROL_DIRECTORY` to change the paths.

Both loads append rows. Check for partial inserts before retrying files.
