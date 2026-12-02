package com.lab.kafkaredis.kafka;

import static com.lab.kafkaredis.kafka.KafkaTopics.HEADERS;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Component;

import com.lab.kafkaredis.common.LabLog;

/** K04 – Header: metadata đi kèm message (trace-id, tenant...) mà không đụng vào payload. */
@Component
public class K04HeadersCase {

    private final KafkaTemplate<String, Object> kafka;
    private final LabLog log;

    public K04HeadersCase(KafkaTemplate<String, Object> kafka, LabLog log) {
        this.kafka = kafka;
        this.log = log;
    }

    public Map<String, Object> send(String message, String tenant) throws Exception {
        String traceId = UUID.randomUUID().toString();
        // cách 1: ProducerRecord + header byte[]
        var record = new ProducerRecord<String, Object>(HEADERS, "k1", message);
        record.headers().add("trace-id", traceId.getBytes(StandardCharsets.UTF_8));
        record.headers().add("tenant", tenant.getBytes(StandardCharsets.UTF_8));
        kafka.send(record).get(10, TimeUnit.SECONDS);

        // cách 2: Spring Message + MessageBuilder (header được header-mapper chuyển đổi)
        kafka.send(MessageBuilder.withPayload(message + " (qua MessageBuilder)")
                .setHeader(KafkaHeaders.TOPIC, HEADERS)
                .setHeader(KafkaHeaders.KEY, "k2")
                .setHeader("trace-id", traceId)
                .setHeader("tenant", tenant)
                .build()).get(10, TimeUnit.SECONDS);
        return Map.of("traceId", traceId, "tenant", tenant);
    }

    @KafkaListener(id = "k04-headers", topics = HEADERS, groupId = "lab-headers")
    public void onMessage(ConsumerRecord<String, Object> rec) {
        log.add("kafka.k04", "'%s' headers=%s", rec.value(), KafkaSupport.headers(rec));
    }
}
