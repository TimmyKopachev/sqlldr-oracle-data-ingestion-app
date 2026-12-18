package org.app.oracle.sqlldr.ingestion.process;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

public final class SqlLoader {

    private static final String JDBC_PREFIX = "jdbc:oracle:thin:@";
    private static final System.Logger LOG = System.getLogger(SqlLoader.class.getName());

    private final String executable;
    private final String userId;
    private final String password;

    public SqlLoader(String executable, String jdbcUrl, String username, String password) {
        if (!jdbcUrl.startsWith(JDBC_PREFIX + "//")) {
            throw new IllegalArgumentException("Expected jdbc:oracle:thin:@//host:port/service");
        }
        this.executable = executable;
        this.userId = username + "@" + jdbcUrl.substring(JDBC_PREFIX.length());
        this.password = password;
    }

    public void load(Path feed, long rows) throws IOException, InterruptedException {
        Path output = Files.createTempDirectory(Files.createDirectories(Path.of("target/sqlldr")), "cash-");
        var builder = new ProcessBuilder(executable, "userid=" + userId,
                "control=data/upstream/control/CASH.ctl", "data=" + feed, "load=" + rows,
                "log=" + output.resolve("cash.log"), "bad=" + output.resolve("cash.bad"),
                "discard=" + output.resolve("cash.dsc"))
                .redirectErrorStream(true)
                .redirectOutput(output.resolve("console.log").toFile());
        builder.environment().remove("ORACLE_PASSWORD");
        builder.environment().remove("SPRING_DATASOURCE_PASSWORD");
        builder.environment().put("NLS_LANG", "AMERICAN_AMERICA.AL32UTF8");
        LOG.log(System.Logger.Level.INFO, "Loading {0} rows from {1}. Diagnostics in {2}", rows, feed, output);
        Process process = builder.start();
        try {
            // SQL*Loader prompts for the password when USERID contains only user and service.
            try (var input = process.outputWriter(java.nio.charset.StandardCharsets.UTF_8)) {
                input.write(password);
                input.newLine();
            }
            if (!process.waitFor(5, TimeUnit.MINUTES)) {
                throw new IllegalStateException("SQL*Loader timed out. Check " + output);
            }
            if (process.exitValue() != 0) {
                throw new IllegalStateException("SQL*Loader exit " + process.exitValue() + ". Check " + output);
            }
            LOG.log(System.Logger.Level.INFO, "SQL*Loader completed for {0}", feed);
        } finally {
            if (process.isAlive()) {
                process.destroyForcibly();
            }
        }
    }
}
