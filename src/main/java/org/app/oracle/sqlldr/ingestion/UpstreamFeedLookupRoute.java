package org.app.oracle.sqlldr.ingestion;

import lombok.RequiredArgsConstructor;
import org.apache.camel.Exchange;
import org.apache.camel.builder.RouteBuilder;
import org.app.oracle.sqlldr.ingestion.service.UpstreamFeedService;
import org.springframework.stereotype.Component;

import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.regex.Pattern;

@Component
@RequiredArgsConstructor
public class UpstreamFeedLookupRoute extends RouteBuilder {

    // Camel's file include filter is case-insensitive by default.
    private static final Pattern FEED_NAME = Pattern.compile("(?-i)([0-9]{8})_(assets|holdings)[.]csv");

    private final UpstreamFeedService upstreamFeedService;

    @Override
    public void configure() {
        from("file:{{ingestion.feed-directory}}"
                + "?initialDelay={{ingestion.poll-ms}}&delay={{ingestion.poll-ms}}"
                + "&include=RAW(" + FEED_NAME.pattern() + ")"
                + "&useFixedDelay=false&sortBy=file:name&synchronous=true&readLock=changed"
                + "&move=.processed&moveFailed=.failed")
                .routeId("upstream-feed-lookup")
                .process(this::setFeedHeaders)
                .bean(upstreamFeedService, "ingest");
    }

    private void setFeedHeaders(Exchange exchange) {
        var message = exchange.getMessage();
        String fileName = message.getHeader(Exchange.FILE_NAME_ONLY, String.class);
        var match = FEED_NAME.matcher(fileName);
        if (!match.matches()) {
            throw new IllegalArgumentException("Invalid feed filename: " + fileName);
        }
        LocalDate date = LocalDate.parse(match.group(1), DateTimeFormatter.BASIC_ISO_DATE);
        message.setHeader(UpstreamFeedService.FILE_NAME, fileName);
        message.setHeader(UpstreamFeedService.TYPE, match.group(2));
        message.setHeader(UpstreamFeedService.DATE, date);
    }
}
