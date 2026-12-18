package org.app.oracle.sqlldr.ingestion.data;

import java.nio.file.Path;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.Objects;
import java.util.regex.Pattern;

public final class IngestUpstreamRequest {

    private static final Pattern FILE_NAME = Pattern.compile("([0-9]{8})_(CASH)[.]csv");

    private final Path sourceFile;
    private final String fileName;
    private final String type;
    private final LocalDate asOfDate;

    public IngestUpstreamRequest(Path sourceFile) {
        this.sourceFile = Objects.requireNonNull(sourceFile, "sourceFile");
        this.fileName = Objects.toString(sourceFile.getFileName(), "");
        var matcher = FILE_NAME.matcher(fileName);
        if (!matcher.matches()) {
            throw new IllegalArgumentException("Expected yyyyMMdd_CASH.csv, got " + sourceFile);
        }
        this.type = matcher.group(2);
        try {
            this.asOfDate = LocalDate.parse(matcher.group(1), DateTimeFormatter.BASIC_ISO_DATE);
        } catch (DateTimeParseException e) {
            throw new IllegalArgumentException("Invalid as-of date in " + fileName, e);
        }
    }

    public Path sourceFile() {
        return sourceFile;
    }

    public String fileName() {
        return fileName;
    }

    public String type() {
        return type;
    }

    public LocalDate asOfDate() {
        return asOfDate;
    }
}
