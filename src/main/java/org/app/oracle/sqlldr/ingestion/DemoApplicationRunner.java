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

    private final UpstreamFeedService upstreamFeedService;

    public static void main(String[] args) {
        new SpringApplicationBuilder()
                .sources(DemoApplicationRunner.class)
                .bannerMode(Banner.Mode.OFF)
                .run(args);
    }

    @Override
    public void run(ApplicationArguments args) {
        for (var result : upstreamFeedService.ingest().join()) {
            if (result.exitCode() != 0) {
                throw new IllegalStateException("sqlldr exited with " + result.exitCode() + " for " + result.sourceFile());
            }
        }
    }
}
