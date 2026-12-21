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
import java.util.List;

@Component
public class IngestionDataFlowHandler {

    private final String executable;
    private final String userId;
    private final String password;

    public IngestionDataFlowHandler(@Value("${ingestion.sqlldr}") String executable, DataSourceProperties database) {
        this.executable = executable;
        this.userId = database.getUsername() + "@" + database.getUrl().replace("jdbc:oracle:thin:@", "");
        this.password = database.getPassword();
    }

    public SqlLoaderResult ingest(Path sourceFile, Path controlFile) {
        var loader = new SqlLoader(executable, userId, controlFile, sourceFile);
        try {
            return new SqlLoaderResult(loader.execute(password), sourceFile);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    private record SqlLoader(String executable, String userId, Path controlFile, Path sourceFile) {

        private List<String> command() {
            return List.of(executable,
                    "userid=" + userId,
                    "control=" + controlFile,
                    "data=" + sourceFile);
        }

        private int execute(String password) throws IOException, InterruptedException {
            var builder = new ProcessBuilder(command());
            builder.environment().remove("ORACLE_PASSWORD");
            builder.environment().remove("SPRING_DATASOURCE_PASSWORD");
            builder.environment().put("NLS_LANG", "AMERICAN_AMERICA.AL32UTF8");
            builder.redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.DISCARD);

            var process = builder.start();
            try {
                try (var input = new PrintWriter(process.getOutputStream(), true, StandardCharsets.UTF_8)) {
                    input.println(password);
                }
                return process.waitFor();
            } finally {
                if (process.isAlive()) {
                    process.destroyForcibly().waitFor();
                }
            }
        }
    }
}
