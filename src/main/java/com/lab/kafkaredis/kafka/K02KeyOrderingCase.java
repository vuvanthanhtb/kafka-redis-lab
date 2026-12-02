package com.lab.kafkaredis.kafka;

import static com.lab.kafkaredis.kafka.KafkaTopics.ORDERS;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.kafka.support.SendResult;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

import com.lab.kafkaredis.common.LabLog;
import com.lab.kafkaredis.kafka.model.OrderEvent;

/**
 * K02 – Key quyết định partition, thứ tự chỉ được đảm bảo trong một partition.
 * Gửi nhiều đơn cho vài khách hàng (key = customerId); consumer group có 3 luồng
 * (concurrency = 3, mỗi luồng giữ 1 partition) và kiểm tra seq của từng khách luôn tăng dần.
 */
@Component
public class K02KeyOrderingCase {

    private final KafkaTemplate<String, Object> kafka;
    private final LabLog log;
    private final Map<String, Integer> lastSeq = new ConcurrentHashMap<>();
    private final AtomicInteger outOfOrder = new AtomicInteger();

    public K02KeyOrderingCase(KafkaTemplate<String, Object> kafka, LabLog log) {
        this.kafka = kafka;
        this.log = log;
    }

    /** @return khách hàng → partition mà Kafka đã chọn cho key đó */
    public Map<String, Object> sendOrders(int customers, int ordersPerCustomer) {
        List<CompletableFuture<SendResult<String, Object>>> futures = new ArrayList<>();
        for (int seq = 1; seq <= ordersPerCustomer; seq++) {
            for (int c = 1; c <= customers; c++) {
                String customer = "C" + c;
                var event = new OrderEvent(UUID.randomUUID().toString().substring(0, 8), customer, seq,
                        BigDecimal.valueOf(ThreadLocalRandom.current().nextInt(10, 500)),
                        OrderEvent.Priority.NORMAL, Instant.now());
                futures.add(kafka.send(ORDERS, customer, event));
            }
        }
        Map<String, Integer> partitionOf = new TreeMap<>();
        futures.forEach(f -> {
            var r = f.join();
            partitionOf.put(r.getProducerRecord().key(), r.getRecordMetadata().partition());
        });
        return Map.of("sent", futures.size(), "partitionByCustomer", partitionOf,
                "note", "Cùng key → cùng partition → cùng consumer thread → đúng thứ tự");
    }

    public Map<String, Object> stats() {
        return Map.of("lastSeqByCustomer", new TreeMap<>(lastSeq), "outOfOrder", outOfOrder.get());
    }

    @KafkaListener(id = "k02-orders", topics = ORDERS, groupId = "lab-orders", concurrency = "3")
    public void onOrder(OrderEvent order,
                        @Header(KafkaHeaders.RECEIVED_KEY) String key,
                        @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                        @Header(KafkaHeaders.OFFSET) long offset) {
        Integer prev = lastSeq.put(key, order.seq());
        boolean ok = prev == null || order.seq() > prev || order.seq() == 1;
        if (!ok) outOfOrder.incrementAndGet();
        log.add("kafka.k02", "%s seq=%d → partition %d offset %d %s",
                key, order.seq(), partition, offset, ok ? "" : "⚠ SAI THỨ TỰ");
    }
}
