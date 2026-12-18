# Oracle SQL*Loader cash feed

Spring Boot runs Liquibase over JDBC to create CASH_BALANCE. Run the Oracle
SQL*Loader client separately to ingest the CSV. The Java pipeline is still a stub.

## Create the table

Use Java 21, Maven and an existing Oracle schema with table creation privileges
and tablespace quota. The current Compose image provides Oracle Linux only.
From the repository root in Bash, set the connection details and run the app.

```bash
export ORACLE_USERNAME=cash_demo
export ORACLE_JDBC_URL=jdbc:oracle:thin:@//localhost:1521/FREEPDB1
read -rsp 'Oracle password: ' ORACLE_PASSWORD
export ORACLE_PASSWORD
echo
mvn spring-boot:run
unset ORACLE_PASSWORD
```

## Load the feed

Run from the same directory with sqlldr on PATH. Use the same schema and
service as above. SQL*Loader prompts for the password.

```bash
NLS_LANG=AMERICAN_AMERICA.AL32UTF8 sqlldr userid="$ORACLE_USERNAME@//localhost:1521/FREEPDB1" control=data/upstream/control/CASH.ctl log=cash.log bad=cash.bad
```

Check cash.log for six loaded rows and zero rejects. For a different feed,
pass `data=path/to/file.csv` to override INFILE. The first line is skipped.
Use ISO dates and a decimal point. APPEND preserves existing rows. Replaying
the same account, currency and date causes a primary key rejection.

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
