package com.lab.kafkaredis.kafka;

import static com.lab.kafkaredis.kafka.KafkaTopics.BASIC;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import com.lab.kafkaredis.common.LabLog;

/**
 * K03 – Các kiểu gửi: đồng bộ (chờ ack), bất đồng bộ (callback), fire-and-forget,
 * và chỉ định partition/timestamp cụ thể. Consumer của K01 sẽ in ra message.
 */
@Component
public class K03SendModesCase {

    private final KafkaTemplate<String, Object> kafka;
    private final LabLog log;

    public K03SendModesCase(KafkaTemplate<String, Object> kafka, LabLog log) {
        this.kafka = kafka;
        this.log = log;
    }

    public Map<String, Object> send(String mode, String message, Integer partition) throws Exception {
        long start = System.nanoTime();
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("mode", mode);
        switch (mode) {
            case "sync" -> out.put("metadata",
                    KafkaSupport.meta(kafka.send(BASIC, "sync", message).get(10, TimeUnit.SECONDS)));
            case "async" -> {
                kafka.send(BASIC, "async", message).whenComplete((r, ex) -> {
                    if (ex != null) log.add("kafka.k03", "gửi lỗi: %s", ex.getMessage());
                    else log.add("kafka.k03", "callback: đã ghi vào partition %d offset %d",
                            r.getRecordMetadata().partition(), r.getRecordMetadata().offset());
                });
                out.put("note", "trả về ngay, kết quả nằm trong callback (xem /api/logs?channel=kafka.k03)");
            }
            case "fire-and-forget" -> {
                kafka.send(BASIC, message);
                out.put("note", "không chờ, không callback: nhanh nhất nhưng không biết có lỗi hay không");
            }
            case "partition" -> {
                int p = partition == null ? 0 : partition;
                var record = new ProducerRecord<String, Object>(BASIC, p, System.currentTimeMillis() - 60_000,
                        "pinned", message);
                out.put("metadata", KafkaSupport.meta(kafka.send(record).get(10, TimeUnit.SECONDS)));
                out.put("note", "ghi thẳng vào partition " + p + " với timestamp lùi 60s");
            }
            default -> throw new IllegalArgumentException("mode phải là sync | async | fire-and-forget | partition");
        }
        out.put("elapsedMicros", (System.nanoTime() - start) / 1000);
        return out;
    }
}
