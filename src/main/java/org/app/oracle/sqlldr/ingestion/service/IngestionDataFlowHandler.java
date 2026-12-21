package org.app.oracle.sqlldr.ingestion.service;

import org.apache.commons.lang3.tuple.Pair;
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
            throw new UncheckedIOException(e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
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
           var builder = new ProcessBuilder(command());
           builder.redirectErrorStream(true)
                   .redirectOutput(ProcessBuilder.Redirect.DISCARD);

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
