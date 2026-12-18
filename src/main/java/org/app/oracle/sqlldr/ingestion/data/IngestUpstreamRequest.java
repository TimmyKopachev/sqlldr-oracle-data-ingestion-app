package org.app.oracle.sqlldr.ingestion.data;


import lombok.Data;

import java.util.Objects;

@Data
public class IngestUpstreamRequest {
    // file source: /data/upstream/feeds/20261218_CASH.csv
    private String sourceFile;

    private String fileName;
    private String type;
    private String asOfDate;

    public IngestUpstreamRequest(String sourceFile) {
        Objects.requireNonNull(sourceFile);
        this.sourceFile = sourceFile;

        initializeDataBySourceFile(sourceFile);
    }

    private void initializeDataBySourceFile(String sourceFile) {
        this.fileName = null; //
        this.type = null;
        this.asOfDate = null;
    }
}
