package org.app.oracle.sqlldr.ingestion.service;

import org.app.oracle.sqlldr.ingestion.config.IngestionProperties;
import org.app.oracle.sqlldr.ingestion.data.SqlLoaderResult;
import org.app.oracle.sqlldr.ingestion.process.IngestionPipeline;
import org.springframework.boot.autoconfigure.jdbc.DataSourceProperties;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

@Component
public class IngestionDataFlowHandler {

    private static final System.Logger LOG = System.getLogger(IngestionDataFlowHandler.class.getName());

    private final IngestionProperties settings;
    private final SqlLoader sqlLoader;

    public IngestionDataFlowHandler(IngestionProperties settings, DataSourceProperties dataSource) {
        this.settings = settings;
        this.sqlLoader = new SqlLoader(settings, dataSource);
    }

    public SqlLoaderResult handlePipelineProcess(IngestionPipeline pipeline) {
        var request = pipeline.request();
        Path control = settings.controlDirectory().resolve(request.type() + ".ctl");
        if (!Files.isRegularFile(control) || !Files.isReadable(control)) {
            throw new IllegalArgumentException("Cannot read SQL*Loader control file " + control);
        }
        try {
            long rows = pipeline.countDetailRows();
            Path output = Files.createTempDirectory(Files.createDirectories(settings.outputDirectory()), "cash-");
            var parameters = new LoadParameters(control, request.sourceFile(), rows, output);
            LOG.log(System.Logger.Level.INFO, "Loading {0} rows from {1} using {2}", rows, request.fileName(), control);
            var result = sqlLoader.execute(parameters);
            LOG.log(result.isSuccessful() ? System.Logger.Level.INFO : System.Logger.Level.WARNING,
                    "SQL*Loader {0} (exit {1}). Diagnostics in {2}", result.status(), result.exitCode(), output);
            return result;
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot ingest " + request.sourceFile(), e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while loading " + request.fileName(), e);
        }
    }

    private record LoadParameters(Path controlFile, Path feedFile, long rowCount, Path outputDirectory) {
    }

    private static final class SqlLoader {

        private static final String JDBC_PREFIX = "jdbc:oracle:thin:@";

        private final IngestionProperties settings;
        private final String userId;
        private final String password;

        private SqlLoader(IngestionProperties settings, DataSourceProperties dataSource) {
            String url = dataSource.getUrl();
            if (url == null || !url.startsWith(JDBC_PREFIX + "//")) {
                throw new IllegalArgumentException("Expected jdbc:oracle:thin:@//host:port/service");
            }
            this.settings = settings;
            this.userId = dataSource.getUsername() + "@" + url.substring(JDBC_PREFIX.length());
            this.password = dataSource.getPassword();
        }

        private ProcessBuilder command(LoadParameters params) {
            Path output = params.outputDirectory();
            var builder = new ProcessBuilder(settings.sqlldr(),
                    "userid=" + userId,
                    "control=" + params.controlFile(),
                    "data=" + params.feedFile(),
                    "load=" + params.rowCount(),
                    "log=" + output.resolve("cash.log"),
                    "bad=" + output.resolve("cash.bad"),
                    "discard=" + output.resolve("cash.dsc"));
            settings.args().forEach((key, value) -> builder.command().add(key + "=" + value));
            builder.environment().remove("ORACLE_PASSWORD");
            builder.environment().remove("SPRING_DATASOURCE_PASSWORD");
            builder.environment().put("NLS_LANG", "AMERICAN_AMERICA.AL32UTF8");
            return builder.redirectErrorStream(true).redirectOutput(output.resolve("console.log").toFile());
        }

        private SqlLoaderResult execute(LoadParameters params) throws IOException, InterruptedException {
            Process process = command(params).start();
            try {
                sendPassword(process);
                if (!process.waitFor(settings.timeout().toMillis(), TimeUnit.MILLISECONDS)) {
                    throw new IllegalStateException("SQL*Loader timed out. Check " + params.outputDirectory());
                }
                return new SqlLoaderResult(process.exitValue(), params.outputDirectory());
            } finally {
                if (process.isAlive()) {
                    process.destroyForcibly();
                }
            }
        }

        private void sendPassword(Process process) {
            try (var input = process.outputWriter(StandardCharsets.UTF_8)) {
                input.write(password);
                input.newLine();
            } catch (IOException e) {
                // A command-line error can close stdin before the prompt. Still collect the exit code.
                LOG.log(System.Logger.Level.DEBUG, "SQL*Loader closed its input before reading the password", e);
            }
        }
    }
}
