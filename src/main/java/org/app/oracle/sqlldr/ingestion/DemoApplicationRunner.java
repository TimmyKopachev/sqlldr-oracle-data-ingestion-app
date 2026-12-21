package org.app.oracle.sqlldr.ingestion;

import org.springframework.boot.Banner;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.builder.SpringApplicationBuilder;

@SpringBootApplication
public class DemoApplicationRunner {

    public static void main(String[] args) {
        new SpringApplicationBuilder(DemoApplicationRunner.class)
                .bannerMode(Banner.Mode.OFF)
                .run(args);
    }
}
