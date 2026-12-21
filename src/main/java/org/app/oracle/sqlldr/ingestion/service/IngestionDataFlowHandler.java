package org.app.oracle.sqlldr.ingestion.service;

import org.apache.commons.lang3.tuple.Pair;
import org.springframework.boot.autoconfigure.jdbc.DataSourceProperties;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.TimeUnit;

@Component
public class IngestionDataFlowHandler {

    private final String userId;
    private final String password;

    public IngestionDataFlowHandler(DataSourceProperties database) {
        this.userId = database.getUsername() + "@" + database.getUrl().replace("jdbc:oracle:thin:@", "");
        this.password = database.getPassword();
    }

    public Pair<Integer, Path> ingest(Path sourceFile, Path controlFile) {
        var loader = new SqlLoader(userId, controlFile, sourceFile);
        try {
            return Pair.of(loader.execute(password), sourceFile.getFileName());
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot run sqlldr for " + sourceFile, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted sqlldr for " + sourceFile, e);
        }
    }

    private record SqlLoader(String userId, Path controlFile, Path sourceFile) {

        private List<String> command() {
            return List.of("sqlldr",
                    "userid=" + userId,
                    "control=" + controlFile,
                    "data=" + sourceFile);
        }

        private int execute(String password) throws IOException, InterruptedException {
            var builder = new ProcessBuilder(command()).redirectErrorStream(true)
                    .redirectOutput(ProcessBuilder.Redirect.DISCARD);
            builder.environment().remove("ORACLE_PASSWORD");
            builder.environment().remove("SPRING_DATASOURCE_PASSWORD");
            builder.environment().put("NLS_LANG", "AMERICAN_AMERICA.AL32UTF8");

            Process process = builder.start();
            try {
                sendPassword(process, password);
                return process.waitFor();
            } finally {
                if (process.isAlive()) {
                    terminate(process);
                }
            }
        }

        private void sendPassword(Process process, String password) throws IOException, InterruptedException {
            try (var input = process.outputWriter(StandardCharsets.UTF_8)) {
                input.write(password);
                input.newLine();
            } catch (IOException e) {
                // SQL*Loader can exit on a command error before prompting for a password.
                if (!process.waitFor(100, TimeUnit.MILLISECONDS)) {
                    throw e;
                }
            }
        }

        private void terminate(Process process) throws InterruptedException {
            process.destroy();
            try {
                process.waitFor(1, TimeUnit.SECONDS);
            } finally {
                if (process.isAlive()) {
                    process.destroyForcibly().waitFor();
                }
            }
        }
    }
}
