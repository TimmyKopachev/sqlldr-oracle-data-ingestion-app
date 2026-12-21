package org.app.oracle.sqlldr.ingestion.service;

import org.apache.camel.impl.DefaultCamelContext;
import org.app.oracle.sqlldr.ingestion.data.SqlLoaderResult;
import org.app.oracle.sqlldr.ingestion.route.UpstreamFeedRoute;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.any;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

class UpstreamFeedServiceTest {

    @TempDir
    Path inbox;

    private final Path controls = Path.of("controls");
    private final IngestionDataFlowHandler handler = mock(IngestionDataFlowHandler.class);

    @Test
    void pollsNewFilesInOrderAndSkipsHoldingsAfterAssetFailure() throws Exception {
        var service = new UpstreamFeedService(handler, controls);
        var properties = new Properties();
        properties.setProperty("ingestion.feed-directory", inbox.toString());
        properties.setProperty("ingestion.poll-ms", "100");
        when(handler.ingest(any(), any())).thenAnswer(call -> {
            assertTrue(Thread.currentThread().isDaemon());
            Path file = call.getArgument(0);
            return new SqlLoaderResult(file.getFileName().toString().startsWith("second") ? 2 : 0, file);
        });

        try (var camel = new DefaultCamelContext()) {
            camel.getPropertiesComponent().setInitialProperties(properties);
            camel.addRoutes(new UpstreamFeedRoute(service));
            Files.writeString(inbox.resolve("first_HOLDINGS.csv"), "holding");
            Files.writeString(inbox.resolve("first_ASSETS.csv"), "bond");
            Files.writeString(inbox.resolve("other.txt"), "ignored");
            camel.start();
            await().atMost(15, TimeUnit.SECONDS).until(() -> Files.exists(inbox.resolve(".done/first_HOLDINGS.csv")));

            Files.writeString(inbox.resolve("second_ASSETS.csv"), "bond");
            Files.writeString(inbox.resolve("second_HOLDINGS.csv"), "holding");
            await().atMost(15, TimeUnit.SECONDS).until(() -> Files.exists(inbox.resolve(".failed/second_HOLDINGS.csv")));

            var order = inOrder(handler);
            order.verify(handler).ingest(inbox.resolve("first_ASSETS.csv"), controls.resolve("ASSETS.ctl"));
            order.verify(handler).ingest(inbox.resolve("first_HOLDINGS.csv"), controls.resolve("HOLDINGS.ctl"));
            order.verify(handler).ingest(inbox.resolve("second_ASSETS.csv"), controls.resolve("ASSETS.ctl"));
            verifyNoMoreInteractions(handler);
            assertTrue(Files.exists(inbox.resolve("other.txt")));
        } finally {
            service.stop();
        }
    }

    @Test
    void returnsTheCompletedResultInTheCallingScope() {
        var service = new UpstreamFeedService(handler, controls);
        Path file = inbox.resolve("new batch_ASSETS.csv");
        var expected = new SqlLoaderResult(2, file);
        when(handler.ingest(file, controls.resolve("ASSETS.ctl"))).thenReturn(expected);
        try {
            assertEquals(expected, service.ingest(file));
        } finally {
            service.stop();
        }
    }
}
