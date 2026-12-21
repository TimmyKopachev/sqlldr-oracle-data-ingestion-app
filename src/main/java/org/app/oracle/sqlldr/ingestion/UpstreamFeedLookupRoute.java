package org.app.oracle.sqlldr.ingestion;

import lombok.AllArgsConstructor;
import org.apache.camel.builder.RouteBuilder;
import org.app.oracle.sqlldr.ingestion.service.UpstreamFeedService;
import org.springframework.stereotype.Component;

@Component
@AllArgsConstructor
public class UpstreamFeedLookupRoute extends RouteBuilder {

    private final UpstreamFeedService upstreamFeedService;

    @Override
    public void configure() {
        // TODO
        from("""
                file:{{ingestion.feed-directory}}
                    ?initialDelay={{ingestion.poll-ms}}&delay={{ingestion.poll-ms}}"
                    ?&move=.processed&moveFailed=.failed
                """)
                .autoStartup(true)
                .routeDescription("Upstream Feed Router to ingest files from folder by timer lookup process")
                .setHeader("fileName", simple("${file:name}"))
                .to("bean:upstreamFeedService?method=ingest(${header.myHeader})");

    }
}
