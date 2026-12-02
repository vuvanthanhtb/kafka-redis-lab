package com.lab.kafkaredis.kafka;

import static com.lab.kafkaredis.kafka.KafkaTopics.FILTER;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.Map;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import com.lab.kafkaredis.common.LabLog;
import com.lab.kafkaredis.kafka.model.OrderEvent;

/** K12 – Lọc message trước khi vào listener (RecordFilterStrategy, bean "lowPriorityFilter"). */
@Component
public class K12FilterCase {

    private final KafkaTemplate<String, Object> kafka;
    private final LabLog log;

    public K12FilterCase(KafkaTemplate<String, Object> kafka, LabLog log) {
        this.kafka = kafka;
        this.log = log;
    }

    public Map<String, Object> send() {
        OrderEvent.Priority[] all = OrderEvent.Priority.values();
        for (int i = 0; i < 9; i++) {
            var p = all[i % all.length];
            kafka.send(FILTER, new OrderEvent("F" + i, "C1", i, BigDecimal.TEN, p, Instant.now()));
        }
        kafka.flush();
        return Map.of("sent", 9, "expect", "listener chỉ nhận 6 đơn NORMAL/HIGH, 3 đơn LOW bị lọc");
    }

    @KafkaListener(id = "k12-filter", topics = FILTER, groupId = "lab-filter", filter = "lowPriorityFilter")
    public void onOrder(OrderEvent order) {
        log.add("kafka.k12", "nhận %s priority=%s", order.orderId(), order.priority());
    }
}
