# Bond assets and holdings

Run `mvn spring-boot:run` from the repository root with Java 21, Maven,
an Oracle schema and `sqlldr` on PATH. Set `ORACLE_USERNAME` and `ORACLE_PASSWORD`.
The default `ORACLE_JDBC_URL` is `jdbc:oracle:thin:@//localhost:1521/FREEPDB1`.

Liquibase creates the tables. Apache Camel checks `data/upstream/feeds` once a
minute, starting one minute after startup. Set `FEED_DIRECTORY`, `CONTROL_DIRECTORY`
or `SQLLDR_EXECUTABLE` to override the paths.

| Input filename | Control file |
| --- | --- |
| `<batch>_ASSETS.csv` | `ASSETS.ctl` |
| `<batch>_HOLDINGS.csv` | `HOLDINGS.ctl` |

Publish complete CSV files with a unique batch prefix. If both files are present,
assets run first. A standalone holdings file can reference assets already in Oracle.
The service waits for SQL*Loader on a daemon worker. Camel moves files to `.done`
on exit 0 and to `.failed` on a nonzero exit or exception. A pending or failed
assets file blocks its matching holdings file.

Both control files append rows. Check for partial inserts before retrying files
from `.failed`. A normal Spring shutdown interrupts the worker and stops its active
SQL*Loader process.
