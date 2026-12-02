package com.lab.kafkaredis;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.cache.annotation.EnableCaching;

@SpringBootApplication
@EnableCaching
public class KafkaRedisLabApplication {

    public static void main(String[] args) {
        SpringApplication.run(KafkaRedisLabApplication.class, args);
    }
}
