package org.app.oracle.sqlldr.ingestion.data;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.assertEquals;

class SqlLoaderResultTest {

    @ParameterizedTest
    @CsvSource({"0,SUCCESS", "1,FAILURE", "2,WARNING", "3,FATAL", "4,FATAL", "-1,UNKNOWN", "255,UNKNOWN"})
    void classifiesCompletedProcesses(int code, SqlLoaderResult.Status expected) {
        var result = new SqlLoaderResult(code, Path.of("logs"));

        assertEquals(expected, result.status());
        assertEquals(code == 0, result.isSuccessful());
    }
}
