package com.lab.kafkaredis.redis;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;

import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.listener.PatternTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import org.springframework.stereotype.Component;

import com.lab.kafkaredis.common.LabLog;

/**
 * R18 – Keyspace notification: nhận sự kiện khi key HẾT HẠN (OTP hết hạn, giữ chỗ quá giờ, job trễ...).
 * Cần cấu hình Redis {@code notify-keyspace-events Ex} (docker-compose đã bật; nếu chưa, lớp này tự bật).
 * Lưu ý: sự kiện phát khi Redis thực sự xoá key, có thể trễ một chút; Pub/Sub nên có thể mất nếu app offline.
 */
@Component
public class R18KeyspaceEventsCase {

    private final StringRedisTemplate redis;

    public R18KeyspaceEventsCase(StringRedisTemplate redis, RedisConnectionFactory cf,
                                 RedisMessageListenerContainer container, LabLog log) {
        this.redis = redis;
        try (var connection = cf.getConnection()) {
            var current = connection.serverCommands().getConfig("notify-keyspace-events");
            String value = current == null ? "" : current.getProperty("notify-keyspace-events", "");
            if (!value.contains("E") || !(value.contains("x") || value.contains("A"))) {
                connection.serverCommands().setConfig("notify-keyspace-events", "Ex");
                log.add("redis.r18", "đã bật notify-keyspace-events=Ex (trước đó: '%s')", value);
            }
        } catch (Exception e) {
            log.add("redis.r18", "không đọc/ghi được CONFIG (Redis managed?): %s", e.getMessage());
        }
        container.addMessageListener((message, pattern) -> {
            String key = new String(message.getBody(), StandardCharsets.UTF_8);
            if (key.startsWith("lab:")) {
                log.add("redis.r18", "key HẾT HẠN: %s (kênh %s)", key,
                        new String(message.getChannel(), StandardCharsets.UTF_8));
            }
        }, new PatternTopic("__keyevent@*__:expired"));
    }

    public Map<String, Object> setWithTtl(String key, long seconds) {
        if (!key.startsWith("lab:")) key = "lab:ks:" + key;
        redis.opsForValue().set(key, "sẽ hết hạn", Duration.ofSeconds(seconds));
        return Map.of("key", key, "ttlSeconds", seconds, "watch", "GET /api/logs?channel=redis.r18 sau " + seconds + "s");
    }
}
