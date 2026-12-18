package org.app.oracle.sqlldr.ingestion.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;

@ConfigurationProperties("ingestion")
public record IngestionProperties(String sqlldr, Path controlDirectory, Path outputDirectory,
                                  Duration timeout, Map<Argument, String> args) {

    // Keep credentials, file paths and the validated LOAD boundary under the handler's control.
    public enum Argument {
        SILENT, ERRORS, ROWS, READSIZE, STREAMSIZE, COLUMNARRAYROWS
    }

    public IngestionProperties {
        args = args == null ? Map.of() : Map.copyOf(args);
    }
}
