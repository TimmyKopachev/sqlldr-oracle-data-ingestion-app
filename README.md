# Oracle SQL*Loader cash feed

Spring Boot applies Liquibase over JDBC, then DemoApplicationRunner loads
`data/upstream/feeds/20261218_CASH.csv` through the native Oracle SQL*Loader
client. The JDBC driver alone cannot run a control file.

## Run once against an empty demo table

Use JDK 21, Maven, an Oracle schema with table creation privileges and quota,
and Oracle SQL*Loader on PATH. The Compose image provides Oracle Linux only.
Run from the repository root in Bash. Override SQLLDR_EXECUTABLE with the
path to sqlldr or sqlldr.exe if needed.

```bash
export ORACLE_USERNAME=cash_demo
export ORACLE_JDBC_URL=jdbc:oracle:thin:@//localhost:1521/FREEPDB1
read -rsp 'Oracle password: ' ORACLE_PASSWORD
export ORACLE_PASSWORD
echo
mvn spring-boot:run
unset ORACLE_PASSWORD
```

Use an Easy Connect URL as shown. Java derives the loader service from the
JDBC URL and supplies the password through standard input. Each startup
attempts an APPEND. Use a fresh demo schema for a repeat run. Replaying
duplicate keys in direct mode can leave the primary key index unusable.

## Feed contract

Keep the file unchanged during the run. Each UTF-8 record occupies one line.
Java checks the START header and counts D records dated to match the filename
up to the first END line. A missing trailer or an empty batch fails before launch.
The command for the sample is equivalent to the following, with a password
prompt and per-run diagnostic paths supplied by Java.

```bash
NLS_LANG=AMERICAN_AMERICA.AL32UTF8 sqlldr userid="$ORACLE_USERNAME@//localhost:1521/FREEPDB1" control=data/upstream/control/CASH.ctl data=data/upstream/feeds/20261218_CASH.csv load=6
```

SKIP ignores the header. POSITION(3) starts after D and its comma. WHEN filters
individual records. LOAD sets the boundary so later batches cannot be loaded.
Serial direct path requires exclusive write access. READSIZE and STREAMSIZE
are 1 MiB each and COLUMNARRAYROWS is 5000. These are demo settings.

## Java invocation

`IngestUpstreamRequest` extracts and validates the filename, type and date
once in its constructor. The pipeline reads the feed to find the batch size.
`IngestionDataFlowHandler` resolves `CASH.ctl` from the saved type. Its private
`SqlLoader` class starts a new process with separate arguments for the user,
control file, feed, row limit and diagnostic files.

Configure the executable, directories and timeout under `ingestion` in
`application.yml`. Optional `args` entries become additional command arguments.
The supported keys are `SILENT`, `ERRORS`, `ROWS`, `READSIZE`, `STREAMSIZE`
and `COLUMNARRAYROWS`. For example, this setting adds `SILENT=HEADER`.

```yaml
ingestion:
  args:
    SILENT: HEADER
```

## Checking the result

`UpstreamFeedService.ingest(...)` returns a `SqlLoaderResult` with the raw
exit code, status and diagnostics directory. The demo runner accepts only
`isSuccessful() == true`. The [Oracle exit code reference](https://docs.oracle.com/en/database/oracle/oracle-database/19/sutil/oracle-sql-loader-commands.html)
describes the following outcomes.

| Code | Java status | Meaning |
| --- | --- | --- |
| 0 | SUCCESS | All rows loaded |
| 1 | FAILURE | Invalid command, syntax or unrecoverable Oracle error |
| 2 | WARNING | Rows rejected or discarded, or load discontinued |
| 3 on Unix/Linux, 4 on Windows | FATAL | Operating system error |
| Other, including -1 | UNKNOWN | Unrecognized process result |

Launch errors, timeouts and interruptions throw exceptions without inventing
an exit code. The default timeout is five minutes. Inspect `target/sqlldr/cash-*/`
for `console.log`, `cash.log` and any bad or discard files. A failed load can
persist rows independently of Spring. Check rows and index status before retrying.

Run `mvn test` without an Oracle database. The process tests use a temporary
shell script on Linux and macOS.

## Verify in Oracle

```sql
SELECT currency_code, COUNT(*) AS balances, SUM(balance_amount) AS total
FROM cash_balance
WHERE as_of_date = DATE '2026-12-18'
GROUP BY currency_code
ORDER BY currency_code;
```

On an empty table the sample produces two rows per currency, with totals
of EUR 3200.00, PLN 1000.00 and USD 12450.00.
