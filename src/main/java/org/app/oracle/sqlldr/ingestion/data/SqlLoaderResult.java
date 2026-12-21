package org.app.oracle.sqlldr.ingestion.data;

import java.nio.file.Path;

public record SqlLoaderResult(int exitCode, Path sourceFile) {
}
