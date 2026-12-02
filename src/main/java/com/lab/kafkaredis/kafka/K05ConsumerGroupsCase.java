package com.lab.kafkaredis.kafka;

import static com.lab.kafkaredis.kafka.KafkaTopics.BROADCAST;

import java.util.Map;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

import com.lab.kafkaredis.common.LabLog;

/**
 * K05 – Consumer group.
 * <ul>
 *   <li>Trong 1 group: các consumer CHIA NHAU partition (load balancing / competing consumers).</li>
 *   <li>Giữa các group: mỗi group nhận ĐỦ mọi message (publish-subscribe).</li>
 * </ul>
 */
@Component
public class K05ConsumerGroupsCase {

    private final KafkaTemplate<String, Object> kafka;
    private final LabLog log;

    public K05ConsumerGroupsCase(KafkaTemplate<String, Object> kafka, LabLog log) {
        this.kafka = kafka;
        this.log = log;
    }

    public Map<String, Object> send(int count) {
        for (int i = 0; i < count; i++) {
            kafka.send(BROADCAST, "key-" + i, "msg-" + i);
        }
        kafka.flush();
        return Map.of("sent", count,
                "expect", "group A (3 consumer) chia nhau " + count + " message; group B (1 consumer) nhận đủ " + count);
    }

    @KafkaListener(id = "k05-group-a", topics = BROADCAST, groupId = "lab-broadcast-a", concurrency = "3")
    public void groupA(String msg, @Header(KafkaHeaders.RECEIVED_PARTITION) int partition) {
        log.add("kafka.k05.a", "%s từ partition %d", msg, partition);
    }

    @KafkaListener(id = "k05-group-b", topics = BROADCAST, groupId = "lab-broadcast-b")
    public void groupB(String msg, @Header(KafkaHeaders.RECEIVED_PARTITION) int partition) {
        log.add("kafka.k05.b", "%s từ partition %d", msg, partition);
    }
}
