package com.lab.kafkaredis.redis;

import java.time.Duration;
import java.util.List;

import org.springframework.boot.cache.autoconfigure.RedisCacheManagerBuilderCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.cache.RedisCacheConfiguration;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import org.springframework.data.redis.serializer.GenericJacksonJsonRedisSerializer;
import org.springframework.data.redis.serializer.JacksonJsonRedisSerializer;
import org.springframework.data.redis.serializer.RedisSerializationContext.SerializationPair;
import org.springframework.data.redis.serializer.RedisSerializer;

import com.lab.kafkaredis.redis.product.Product;

import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.jsontype.BasicPolymorphicTypeValidator;

@Configuration
public class RedisConfig {

    /**
     * JSON có kèm thông tin kiểu (@class) để đọc lại đúng class Java.
     * Chỉ cho phép các package tin cậy (tránh lỗ hổng deserialization).
     */
    @Bean
    GenericJacksonJsonRedisSerializer jsonRedisSerializer() {
        var validator = BasicPolymorphicTypeValidator.builder()
                .allowIfSubType("com.lab.kafkaredis.")
                .allowIfSubType("java.util.")
                .allowIfSubType("java.lang.")
                .allowIfSubType("java.math.")
                .allowIfSubType("java.time.")
                .build();
        return GenericJacksonJsonRedisSerializer.builder()
                .enableDefaultTyping(validator)
                .enableSpringCacheNullValueSupport()
                .build();
    }

    /**
     * Template key = String, value = JSON. (StringRedisTemplate do Spring Boot tạo sẵn
     * dùng cho mọi thao tác chuỗi thuần.)
     */
    @Bean
    RedisTemplate<String, Object> redisTemplate(RedisConnectionFactory cf, GenericJacksonJsonRedisSerializer json) {
        var template = new RedisTemplate<String, Object>();
        template.setConnectionFactory(cf);
        template.setKeySerializer(RedisSerializer.string());
        template.setHashKeySerializer(RedisSerializer.string());
        template.setValueSerializer(json);
        template.setHashValueSerializer(json);
        return template;
    }

    /** Spring Cache: TTL mặc định 5 phút, prefix "lab:cache:", TTL riêng cho từng cache. */
    @Bean
    RedisCacheManagerBuilderCustomizer cacheCustomizer(GenericJacksonJsonRedisSerializer json) {
        RedisCacheConfiguration defaults = RedisCacheConfiguration.defaultCacheConfig()
                .entryTtl(Duration.ofMinutes(5))
                .prefixCacheNameWith("lab:cache:")
                .serializeValuesWith(SerializationPair.fromSerializer(json));
        return builder -> builder
                .cacheDefaults(defaults)
                // cache có kiểu cố định → serializer gọn, không cần @class
                .withCacheConfiguration("products", defaults.entryTtl(Duration.ofMinutes(10))
                        .serializeValuesWith(SerializationPair.fromSerializer(new JacksonJsonRedisSerializer<>(Product.class))))
                // List<Product>: dùng serializer có kiểu cụ thể (default typing không xử lý tốt List bất biến)
                .withCacheConfiguration("product-search", defaults.entryTtl(Duration.ofSeconds(30))
                        .serializeValuesWith(SerializationPair.fromSerializer(new JacksonJsonRedisSerializer<>(
                                JsonMapper.shared().getTypeFactory().constructCollectionType(List.class, Product.class)))))
                .enableStatistics();
    }

    /** Container chung cho Pub/Sub (R13) và keyspace notification (R18). */
    @Bean
    RedisMessageListenerContainer redisMessageListenerContainer(RedisConnectionFactory cf) {
        var container = new RedisMessageListenerContainer();
        container.setConnectionFactory(cf);
        return container;
    }

    // ───────────── Lua script (nạp 1 lần, gọi bằng EVALSHA) ─────────────

    @Bean
    RedisScript<Long> unlockScript() {
        return script("unlock.lua", Long.class);
    }

    @Bean
    @SuppressWarnings("rawtypes")
    RedisScript<List> slidingWindowScript() {
        return script("sliding_window.lua", List.class);
    }

    @Bean
    @SuppressWarnings("rawtypes")
    RedisScript<List> tokenBucketScript() {
        return script("token_bucket.lua", List.class);
    }

    @Bean
    RedisScript<Long> flashSaleScript() {
        return script("flash_sale.lua", Long.class);
    }

    private static <T> RedisScript<T> script(String file, Class<T> type) {
        var s = new DefaultRedisScript<T>();
        s.setLocation(new ClassPathResource("scripts/" + file));
        s.setResultType(type);
        return s;
    }
}
