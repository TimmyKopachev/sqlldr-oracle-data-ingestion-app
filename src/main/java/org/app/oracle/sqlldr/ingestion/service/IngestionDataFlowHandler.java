package org.app.oracle.sqlldr.ingestion.service;

import org.app.oracle.sqlldr.ingestion.data.SqlLoaderResult;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.jdbc.DataSourceProperties;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.io.PrintWriter;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;

@Component
public class IngestionDataFlowHandler {

    private final SqlLoader sqlLoader;

    public IngestionDataFlowHandler(@Value("${ingestion.sqlldr}") String executable, DataSourceProperties database) {
        this.sqlLoader = new SqlLoader(executable, database);
    }

    public SqlLoaderResult ingest(Path sourceFile, Path controlFile) {
        try {
            return new SqlLoaderResult(sqlLoader.execute(sourceFile, controlFile), sourceFile);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private static final class SqlLoader {

        private final String executable;
        private final String userId;
        private final String password;

        private SqlLoader(String executable, DataSourceProperties database) {
            this.executable = executable;
            this.userId = database.getUsername() + "@" + database.getUrl().replace("jdbc:oracle:thin:@", "");
            this.password = database.getPassword();
        }

        private int execute(Path sourceFile, Path controlFile) throws IOException, InterruptedException {
            var command = new ProcessBuilder(executable, "userid=" + userId,
                    "control=" + controlFile, "data=" + sourceFile);
            command.environment().remove("ORACLE_PASSWORD");
            command.environment().remove("SPRING_DATASOURCE_PASSWORD");
            command.environment().put("NLS_LANG", "AMERICAN_AMERICA.AL32UTF8");
            command.redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.DISCARD);

            var process = command.start();
            try {
                try (var input = new PrintWriter(process.getOutputStream(), true, StandardCharsets.UTF_8)) {
                    input.println(password);
                }
                return process.waitFor();
            } finally {
                if (process.isAlive()) {
                    process.destroyForcibly();
                }
            }
        }
    }
}
