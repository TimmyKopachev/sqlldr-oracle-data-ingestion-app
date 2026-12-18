package org.app.oracle.sqlldr.ingestion.service;

import org.app.oracle.sqlldr.ingestion.config.IngestionProperties;
import org.app.oracle.sqlldr.ingestion.data.SqlLoaderResult;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.autoconfigure.jdbc.DataSourceProperties;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@EnabledOnOs({OS.LINUX, OS.MAC})
class IngestionDataFlowHandlerTest {

    private static final Path SAMPLE = Path.of("data/upstream/feeds/20261218_CASH.csv");

    @TempDir
    Path directory;

    @Test
    void passesEachArgumentSeparatelyAndReturnsWarnings() throws IOException {
        var executable = script("""
                IFS= read -r password
                [ "$password" = 'demo password' ] || exit 1
                [ -z "$ORACLE_PASSWORD$SPRING_DATASOURCE_PASSWORD" ] || exit 1
                printf '%s\\n' "$@"
                exit 2
                """);
        var service = service(executable, Duration.ofSeconds(10));
        Path inputs = Files.createDirectories(directory.resolve("input feeds"));
        Path feed = Files.copy(SAMPLE, inputs.resolve(SAMPLE.getFileName()));

        var result = service.ingest(feed.toString());

        assertEquals(2, result.exitCode());
        assertEquals(SqlLoaderResult.Status.WARNING, result.status());
        Path output = result.diagnostics();
        assertEquals(List.of("userid=demo@//localhost:1521/FREEPDB1",
                "control=" + directory.resolve("control files/CASH.ctl"),
                "data=" + feed, "load=6",
                "log=" + output.resolve("cash.log"),
                "bad=" + output.resolve("cash.bad"),
                "discard=" + output.resolve("cash.dsc"), "SILENT=HEADER"),
                Files.readAllLines(output.resolve("console.log")));
    }

    @Test
    void preservesAnExitBeforeThePasswordPrompt() throws IOException {
        var service = service(script("exit 1"), Duration.ofSeconds(5));

        var result = service.ingest(SAMPLE.toString());

        assertEquals(1, result.exitCode());
        assertEquals(SqlLoaderResult.Status.FAILURE, result.status());
    }

    @Test
    void timeoutIsDistinctFromAnExitCode() throws IOException {
        var service = service(script("exec sleep 30"), Duration.ofMillis(250));
        var error = assertThrows(IllegalStateException.class, () -> service.ingest(SAMPLE.toString()));
        assertTrue(error.getMessage().contains("timed out"));
    }

    @Test
    void missingExecutableIsALaunchFailure() throws IOException {
        var service = service(directory.resolve("missing"), Duration.ofSeconds(5));
        assertThrows(UncheckedIOException.class, () -> service.ingest(SAMPLE.toString()));
    }

    private Path script(String body) throws IOException {
        var executable = Files.writeString(directory.resolve("fake sqlldr"), "#!/bin/sh\n" + body);
        return Files.setPosixFilePermissions(executable, PosixFilePermissions.fromString("rwx------"));
    }

    private UpstreamFeedService service(Path executable, Duration timeout) throws IOException {
        Path controls = Files.createDirectories(directory.resolve("control files"));
        Files.createFile(controls.resolve("CASH.ctl"));
        var settings = new IngestionProperties(executable.toString(), controls, directory.resolve("run logs"),
                timeout, Map.of(IngestionProperties.Argument.SILENT, "HEADER"));
        var dataSource = new DataSourceProperties();
        dataSource.setUrl("jdbc:oracle:thin:@//localhost:1521/FREEPDB1");
        dataSource.setUsername("demo");
        dataSource.setPassword("demo password");
        return new UpstreamFeedService(new IngestionDataFlowHandler(settings, dataSource));
    }
}
