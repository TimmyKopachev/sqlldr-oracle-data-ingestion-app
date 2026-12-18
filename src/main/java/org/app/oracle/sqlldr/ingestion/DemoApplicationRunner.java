package org.app.oracle.sqlldr.ingestion;

import lombok.RequiredArgsConstructor;
import org.app.oracle.sqlldr.ingestion.config.IngestionProperties;
import org.app.oracle.sqlldr.ingestion.service.UpstreamFeedService;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.Banner;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

@SpringBootApplication
@EnableConfigurationProperties(IngestionProperties.class)
@RequiredArgsConstructor
public class DemoApplicationRunner implements ApplicationRunner {

    private final UpstreamFeedService upstreamFeedService;

    public static void main(String[] args) {
        new SpringApplicationBuilder()
                .sources(DemoApplicationRunner.class)
                .bannerMode(Banner.Mode.OFF)
                .run(args);
    }

    @Override
    public void run(ApplicationArguments args) {
        String sourceFile = "data/upstream/feeds/20261218_CASH.csv";
        var result = upstreamFeedService.ingest(sourceFile);
        if (!result.isSuccessful()) {
            throw new IllegalStateException("SQL*Loader " + result.status() + " (exit " + result.exitCode()
                    + "). Check " + result.diagnostics());
        }
    }
}
