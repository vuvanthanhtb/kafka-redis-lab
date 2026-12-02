package com.lab.kafkaredis.combo;

import static com.lab.kafkaredis.kafka.KafkaTopics.IDEMPOTENT;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;

import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import com.lab.kafkaredis.common.LabLog;
import com.lab.kafkaredis.kafka.model.DomainEvent;

/**
 * C01 – Consumer idempotent: Kafka đảm bảo "at-least-once" nên message có thể đến nhiều lần
 * (retry của producer, rebalance, consumer chết trước khi commit). Dùng Redis SET NX theo eventId
 * để chỉ xử lý mỗi sự kiện đúng một lần.
 */
@Component
public class C01IdempotentConsumerCase {

    private static final String BALANCES = "lab:idem:balances";

    private final KafkaTemplate<String, Object> kafka;
    private final StringRedisTemplate redis;
    private final LabLog log;

    public C01IdempotentConsumerCase(KafkaTemplate<String, Object> kafka, StringRedisTemplate redis, LabLog log) {
        this.kafka = kafka;
        this.redis = redis;
        this.log = log;
    }

    /** Gửi CÙNG một sự kiện {@code times} lần (giả lập giao lặp). */
    public Map<String, Object> send(String account, long amount, int times) {
        var event = new DomainEvent(UUID.randomUUID().toString(), account, amount, Instant.now());
        for (int i = 0; i < times; i++) {
            kafka.send(IDEMPOTENT, event.eventId(), event);
        }
        kafka.flush();
        return Map.of("event", event, "sentTimes", times, "expect", "số dư chỉ cộng " + amount + " một lần");
    }

    public Map<Object, Object> balances() {
        return new TreeMap<>(redis.opsForHash().entries(BALANCES));
    }

    @KafkaListener(id = "c01-idempotent", topics = IDEMPOTENT, groupId = "lab-idempotent")
    public void onEvent(DomainEvent event) {
        String marker = "lab:idem:processed:" + event.eventId();
        Boolean first = redis.opsForValue().setIfAbsent(marker, "processing", Duration.ofDays(1));
        if (!Boolean.TRUE.equals(first)) {
            log.add("combo.c01", "BỎ QUA bản trùng của %s", event.eventId());
            return;
        }
        try {
            Long balance = redis.opsForHash().increment(BALANCES, event.account(), event.amount());
            redis.opsForValue().set(marker, "done", Duration.ofDays(1));
            log.add("combo.c01", "xử lý %s: %s += %d → %d", event.eventId(), event.account(), event.amount(), balance);
        } catch (RuntimeException e) {
            redis.delete(marker); // cho phép lần giao sau xử lý lại
            throw e;
        }
    }
}
