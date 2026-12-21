package org.app.oracle.sqlldr.ingestion;

import lombok.RequiredArgsConstructor;
import org.apache.camel.Exchange;
import org.apache.camel.builder.RouteBuilder;
import org.app.oracle.sqlldr.ingestion.service.UpstreamFeedService;
import org.springframework.stereotype.Component;

import java.nio.file.Path;

@Component
@RequiredArgsConstructor
public class UpstreamFeedLookupRoute extends RouteBuilder {

    private final UpstreamFeedService upstreamFeedService;

    @Override
    public void configure() {
        from("file:{{ingestion.feed-directory}}"
                + "?initialDelay={{ingestion.poll-ms}}&delay={{ingestion.poll-ms}}"
                + "&include=RAW(" + UpstreamFeedService.FEED_NAME.pattern() + ")"
                + "&useFixedDelay=false&sortBy=file:name&synchronous=true&readLock=changed"
                + "&move=.processed&moveFailed=.failed")
                .routeId("upstream-feed-lookup")
                .process(exchange -> {
                    String path = exchange.getMessage().getHeader(Exchange.FILE_PATH, String.class);
                    upstreamFeedService.ingest(Path.of(path));
                });
    }
}
