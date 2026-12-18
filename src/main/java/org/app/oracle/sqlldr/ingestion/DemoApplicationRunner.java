package org.app.oracle.sqlldr.ingestion;


import lombok.RequiredArgsConstructor;
import org.app.oracle.sqlldr.ingestion.service.UpstreamFeedService;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.Banner;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.builder.SpringApplicationBuilder;

@SpringBootApplication
@RequiredArgsConstructor
public class DemoApplicationRunner implements ApplicationRunner {

    final UpstreamFeedService upstreamFeedService;

    public static void main(String[] args) {
        new SpringApplicationBuilder()
                .sources(DemoApplicationRunner.class)
                .bannerMode(Banner.Mode.OFF)
                .run(args);
    }

    @Override
    public void run(ApplicationArguments args) throws Exception {
        String sourceFile = "data/upstream/feeds/20261218_CASH.csv";

        upstreamFeedService.ingest(sourceFile);
    }
}
