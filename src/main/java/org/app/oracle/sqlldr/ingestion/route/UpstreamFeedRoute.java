package org.app.oracle.sqlldr.ingestion.route;

import org.apache.camel.Exchange;
import org.apache.camel.builder.RouteBuilder;
import org.app.oracle.sqlldr.ingestion.service.UpstreamFeedService;
import org.springframework.stereotype.Component;

import java.nio.file.Path;

@Component
public class UpstreamFeedRoute extends RouteBuilder {

    private final UpstreamFeedService service;

    public UpstreamFeedRoute(UpstreamFeedService service) {
        this.service = service;
    }

    @Override
    public void configure() {
        from("file:{{ingestion.feed-directory}}"
                + "?initialDelay={{ingestion.poll-ms}}&delay={{ingestion.poll-ms}}"
                + "&include=RAW{.+_(ASSETS|HOLDINGS)[.]csv}&sortBy=ignoreCase:file:name"
                + "&useFixedDelay=false&synchronous=true&readLock=changed"
                + "&move=.done&moveFailed=.failed")
                .process(exchange -> {
                    var path = exchange.getMessage().getHeader(Exchange.FILE_PATH, String.class);
                    var result = service.ingest(Path.of(path));
                    if (result.exitCode() != 0) {
                        throw new IllegalStateException("sqlldr exited with " + result.exitCode()
                                + " for " + result.sourceFile());
                    }
                });
    }
}
