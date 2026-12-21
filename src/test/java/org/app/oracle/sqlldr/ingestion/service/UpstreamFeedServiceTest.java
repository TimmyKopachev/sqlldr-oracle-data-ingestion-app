package org.app.oracle.sqlldr.ingestion.service;

import org.app.oracle.sqlldr.ingestion.data.SqlLoaderResult;
import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

class UpstreamFeedServiceTest {

    private static final Path ASSETS = Path.of("data/upstream/feeds/20261218_ASSETS.csv");
    private static final Path HOLDINGS = Path.of("data/upstream/feeds/20261218_HOLDINGS.csv");
    private static final Path CONTROLS = Path.of("data/upstream/control");

    private final IngestionDataFlowHandler handler = mock(IngestionDataFlowHandler.class);
    private final UpstreamFeedService service = new UpstreamFeedService(handler);

    @Test
    void returnsBothResultsInFeedOrder() {
        var assets = new SqlLoaderResult(0, ASSETS);
        var holdings = new SqlLoaderResult(2, HOLDINGS);
        when(handler.ingest(ASSETS, CONTROLS.resolve("ASSETS.ctl"))).thenReturn(assets);
        when(handler.ingest(HOLDINGS, CONTROLS.resolve("HOLDINGS.ctl"))).thenReturn(holdings);

        assertEquals(List.of(assets, holdings), service.ingest().join());
    }

    @Test
    void skipsHoldingsOnNonzeroAssetExit() {
        var assets = new SqlLoaderResult(1, ASSETS);
        when(handler.ingest(ASSETS, CONTROLS.resolve("ASSETS.ctl"))).thenReturn(assets);

        assertEquals(List.of(assets), service.ingest().join());
        verify(handler).ingest(ASSETS, CONTROLS.resolve("ASSETS.ctl"));
        verifyNoMoreInteractions(handler);
    }
}
