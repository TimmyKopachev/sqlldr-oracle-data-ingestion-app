package org.app.oracle.sqlldr.ingestion.data;

import java.nio.file.Path;

public record SqlLoaderResult(int exitCode, Path diagnostics) {

    public enum Status {
        SUCCESS, FAILURE, WARNING, FATAL, UNKNOWN
    }

    public Status status() {
        return switch (exitCode) {
            case 0 -> Status.SUCCESS;
            case 1 -> Status.FAILURE;
            case 2 -> Status.WARNING;
            case 3, 4 -> Status.FATAL; // Unix/Linux and Windows respectively
            default -> Status.UNKNOWN;
        };
    }

    public boolean isSuccessful() {
        return status() == Status.SUCCESS;
    }
}
