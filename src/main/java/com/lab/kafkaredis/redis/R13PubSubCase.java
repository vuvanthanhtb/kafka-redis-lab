package com.lab.kafkaredis.redis;

import java.nio.charset.StandardCharsets;
import java.util.Map;

import org.springframework.data.redis.connection.MessageListener;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.listener.ChannelTopic;
import org.springframework.data.redis.listener.PatternTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import org.springframework.stereotype.Component;

import com.lab.kafkaredis.common.LabLog;

/**
 * R13 – Pub/Sub: gửi tới mọi subscriber ĐANG kết nối; không lưu trữ, subscriber offline sẽ mất message
 * (cần bền vững → dùng Redis Streams R14 hoặc Kafka).
 * Đăng ký: kênh cố định "lab:chat" và pattern "lab:news:*".
 */
@Component
public class R13PubSubCase {

    private final StringRedisTemplate redis;

    public R13PubSubCase(StringRedisTemplate redis, RedisMessageListenerContainer container, LabLog log) {
        this.redis = redis;
        MessageListener chat = (message, pattern) -> log.add("redis.r13", "[chat] kênh %s: %s",
                new String(message.getChannel(), StandardCharsets.UTF_8),
                new String(message.getBody(), StandardCharsets.UTF_8));
        MessageListener news = (message, pattern) -> log.add("redis.r13", "[news] pattern %s, kênh %s: %s",
                new String(pattern, StandardCharsets.UTF_8),
                new String(message.getChannel(), StandardCharsets.UTF_8),
                new String(message.getBody(), StandardCharsets.UTF_8));
        container.addMessageListener(chat, new ChannelTopic("lab:chat"));
        container.addMessageListener(news, new PatternTopic("lab:news:*"));
    }

    public Map<String, Object> publish(String channel, String message) {
        Long receivers = redis.convertAndSend(channel, message);
        return Map.of("channel", channel, "receivers", receivers == null ? 0 : receivers,
                "note", "receivers = số subscriber nhận được; 0 nghĩa là message đã mất");
    }
}
