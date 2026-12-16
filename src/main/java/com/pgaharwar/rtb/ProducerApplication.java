package com.pgaharwar.rtb;

import java.io.IOException;
import java.util.Map;

import com.pgaharwar.rtb.event.BidRequestResultV1;
import com.pgaharwar.rtb.fixture.FixtureCli;
import org.springdoc.core.customizers.OpenApiCustomizer;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.core.io.ClassPathResource;
import tools.jackson.databind.json.JsonMapper;

@SpringBootApplication
public class ProducerApplication {
    public static void main(String[] args) throws IOException {
        if (args.length > 0 && args[0].equals("fixture")) {
            FixtureCli.run(args);
            return;
        }
        SpringApplication.run(ProducerApplication.class, args);
    }

    @Bean
    OpenApiCustomizer smokeExample(JsonMapper json) throws IOException {
        var sample = new ClassPathResource("smoke-v1.json");
        var example = json.readValue(sample.getContentAsByteArray(), Map.class);
        return openApi -> openApi.getComponents().getSchemas().get(BidRequestResultV1.class.getSimpleName())
                .setExample(example);
    }
}
