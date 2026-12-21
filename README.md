# Bond assets and holdings

Run from the repository root with Java 21, Maven, an Oracle schema and `sqlldr` on PATH.
Set `ORACLE_USERNAME` and `ORACLE_PASSWORD`. The default `ORACLE_JDBC_URL` is
`jdbc:oracle:thin:@//localhost:1521/FREEPDB1`.

```bash
mvn spring-boot:run
```

Liquibase creates `ASSETS` and `HOLDINGS`. One `CompletableFuture` runs the two
SQL*Loader commands in order. Holdings reference `ASSETS.ID` and run only after
the assets command exits with zero.

| Feed | Control file |
| --- | --- |
| `20261218_ASSETS.csv` | `ASSETS.ctl` |
| `20261218_HOLDINGS.csv` | `HOLDINGS.ctl` |

Each file ends after its last detail row. Both control files append rows.
Use empty tables for the sample to avoid duplicate keys.
