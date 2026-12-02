package com.lab.kafkaredis.common;

import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Info;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/** Swagger UI: http://localhost:8080/swagger-ui.html (spec thô ở /v3/api-docs). */
@Configuration
public class OpenApiConfig {

    @Bean
    public OpenAPI labOpenApi() {
        return new OpenAPI().info(new Info()
                .title("kafka-redis-lab")
                .description("Phòng thí nghiệm Spring Boot: mọi tình huống thường gặp của Kafka và Redis. "
                        + "Mỗi case (K01…, R01…, C01…) kích hoạt qua REST; kết quả phía consumer xem ở GET /api/logs?channel=...")
                .version("0.1.0"));
    }
}
