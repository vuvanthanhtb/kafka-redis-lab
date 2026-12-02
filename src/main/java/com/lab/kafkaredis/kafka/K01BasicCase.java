package com.lab.kafkaredis.kafka;

import static com.lab.kafkaredis.kafka.KafkaTopics.BASIC;

import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

import com.lab.kafkaredis.common.LabLog;

/** K01 – Gửi/nhận cơ bản: một producer, một consumer group. */
@Component
public class K01BasicCase {

    private final KafkaTemplate<String, Object> kafka;
    private final LabLog log;

    public K01BasicCase(KafkaTemplate<String, Object> kafka, LabLog log) {
        this.kafka = kafka;
        this.log = log;
    }

    public Map<String, Object> send(String message) throws Exception {
        // không có key → partitioner "sticky" chọn partition
        return KafkaSupport.meta(kafka.send(BASIC, message).get(10, TimeUnit.SECONDS));
    }

    @KafkaListener(id = "k01-basic", topics = BASIC, groupId = "lab-basic")
    public void onMessage(String message,
                          @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                          @Header(KafkaHeaders.OFFSET) long offset) {
        log.add("kafka.k01", "nhận '%s' (partition=%d, offset=%d)", message, partition, offset);
    }
}
