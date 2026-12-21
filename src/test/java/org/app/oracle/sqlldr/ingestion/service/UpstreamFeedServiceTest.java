package org.app.oracle.sqlldr.ingestion.service;

import org.apache.commons.lang3.tuple.Pair;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class UpstreamFeedServiceTest {

    private final IngestionDataFlowHandler handler = mock(IngestionDataFlowHandler.class);
    private final Path controls = Path.of("controls");
    private final UpstreamFeedService service = new UpstreamFeedService(handler, controls, Duration.ofSeconds(1));

    @AfterEach
    void stopWorker() {
        service.stop();
    }

    @Test
    void dispatchesBySuffixAndPropagatesNonzeroExit(@TempDir Path inbox) {
        var assets = inbox.resolve("20261221_assets.csv");
        var holdings = inbox.resolve("20261221_holdings.csv");
        when(handler.ingest(assets, controls.resolve("ASSETS.ctl"))).thenReturn(Pair.of(0, assets.getFileName()));
        when(handler.ingest(holdings, controls.resolve("HOLDINGS.ctl"))).thenReturn(Pair.of(2, holdings.getFileName()));

        service.ingest(assets);
        var failure = assertThrows(CompletionException.class, () -> service.ingest(holdings));
        assertTrue(failure.getCause().getMessage().contains("exited with 2"));
    }

    @Test
    void rejectsInvalidFeedNamesBeforeLaunch() {
        assertThrows(CompletionException.class, () -> service.ingest(Path.of("20261221_ASSETS.csv")));
        assertThrows(CompletionException.class, () -> service.ingest(Path.of("20260229_assets.csv")));
        verifyNoInteractions(handler);
    }

    @Test
    void timeoutInterruptsTheLoadBeforeReturning() {
        var file = Path.of("20261222_assets.csv");
        var interrupted = new AtomicBoolean();
        when(handler.ingest(file, controls.resolve("ASSETS.ctl"))).thenAnswer(call -> {
            try {
                TimeUnit.SECONDS.sleep(10);
            } catch (InterruptedException e) {
                interrupted.set(true);
                throw e;
            }
            return Pair.of(0, file);
        });

        var failure = assertThrows(CompletionException.class, () -> service.ingest(file));
        assertInstanceOf(TimeoutException.class, failure.getCause());
        assertTrue(interrupted.get());
    }
}
