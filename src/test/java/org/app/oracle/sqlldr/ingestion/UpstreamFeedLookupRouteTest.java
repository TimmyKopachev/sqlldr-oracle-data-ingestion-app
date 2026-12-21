package org.app.oracle.sqlldr.ingestion;

import org.apache.camel.impl.DefaultCamelContext;
import org.apache.commons.lang3.tuple.Pair;
import org.app.oracle.sqlldr.ingestion.service.IngestionDataFlowHandler;
import org.app.oracle.sqlldr.ingestion.service.UpstreamFeedService;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.LocalDate;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

class UpstreamFeedLookupRouteTest {

    @Test
    void bindsParsedHeadersBeforeDispatch(@TempDir Path inbox) throws Exception {
        var controls = Path.of("controls");
        var handler = mock(IngestionDataFlowHandler.class);
        var service = spy(new UpstreamFeedService(handler, inbox, controls, Duration.ofSeconds(5)));
        var source = Files.writeString(inbox.resolve("20240229_holdings.csv"), "sample");
        var invalid = Files.writeString(inbox.resolve("20260229_assets.csv"), "invalid date");
        var ignored = Files.writeString(inbox.resolve("20261221_ASSETS.csv"), "uppercase");
        when(handler.ingest(source, controls.resolve("HOLDINGS.ctl"))).thenReturn(Pair.of(0, source.getFileName()));

        try (var camel = new DefaultCamelContext()) {
            var properties = new Properties();
            properties.setProperty("ingestion.feed-directory", inbox.toString());
            properties.setProperty("ingestion.poll-ms", "100");
            camel.getPropertiesComponent().setInitialProperties(properties);
            camel.addRoutes(new UpstreamFeedLookupRoute(service));
            camel.start();

            await().atMost(15, TimeUnit.SECONDS).until(() ->
                    Files.exists(inbox.resolve(".processed").resolve(source.getFileName()))
                            && Files.exists(inbox.resolve(".failed").resolve(invalid.getFileName())));
            verify(service).ingest("20240229_holdings.csv", "holdings", LocalDate.of(2024, 2, 29));
            verify(handler).ingest(source, controls.resolve("HOLDINGS.ctl"));
            verifyNoMoreInteractions(handler);
            assertTrue(Files.exists(ignored));
        } finally {
            service.stop();
        }
    }
}
