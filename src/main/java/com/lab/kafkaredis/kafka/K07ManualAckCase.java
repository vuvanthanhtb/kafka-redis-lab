package com.lab.kafkaredis.kafka;

import static com.lab.kafkaredis.kafka.KafkaTopics.MANUAL_ACK;

import java.time.Duration;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import com.lab.kafkaredis.common.LabLog;

/**
 * K07 – Commit offset thủ công (AckMode.MANUAL_IMMEDIATE).
 * Message chứa "nack" sẽ bị từ chối lần đầu → ack.nack(1s) → Kafka giao lại → lần hai mới ack.
 */
@Component
public class K07ManualAckCase {

    private final KafkaTemplate<String, Object> kafka;
    private final LabLog log;
    private final Set<Long> nacked = ConcurrentHashMap.newKeySet();

    public K07ManualAckCase(KafkaTemplate<String, Object> kafka, LabLog log) {
        this.kafka = kafka;
        this.log = log;
    }

    public Map<String, Object> send(String message) throws Exception {
        return KafkaSupport.meta(kafka.send(MANUAL_ACK, message).get());
    }

    @KafkaListener(id = "k07-manual-ack", topics = MANUAL_ACK, groupId = "lab-manual-ack",
            containerFactory = "manualAckFactory")
    public void onMessage(ConsumerRecord<String, Object> rec, Acknowledgment ack) {
        String value = String.valueOf(rec.value());
        if (value.contains("nack") && nacked.add(rec.offset())) {
            log.add("kafka.k07", "NACK offset %d '%s' → seek lại, giao lại sau 1s", rec.offset(), value);
            ack.nack(Duration.ofSeconds(1));
            return;
        }
        log.add("kafka.k07", "xử lý xong offset %d '%s' → ACK (commit offset %d)", rec.offset(), value, rec.offset() + 1);
        ack.acknowledge();
    }
}
