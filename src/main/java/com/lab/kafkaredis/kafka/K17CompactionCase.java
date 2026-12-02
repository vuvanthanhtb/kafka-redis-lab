package com.lab.kafkaredis.kafka;

import static com.lab.kafkaredis.kafka.KafkaTopics.COMPACTED;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import com.lab.kafkaredis.common.LabLog;

/**
 * K17 – Topic nén log (cleanup.policy=compact) làm "bảng" key → giá trị mới nhất.
 * Gửi value = null (tombstone) để xoá key. Mỗi lần ứng dụng khởi động, listener dùng group
 * ngẫu nhiên nên đọc lại toàn bộ topic để dựng lại view (giống KTable).
 */
@Component
public class K17CompactionCase {

    private final KafkaTemplate<String, Object> kafka;
    private final ConsumerFactory<Object, Object> consumerFactory;
    private final LabLog log;
    private final Map<String, Object> view = new ConcurrentHashMap<>();

    public K17CompactionCase(KafkaTemplate<String, Object> kafka, ConsumerFactory<Object, Object> consumerFactory,
                             LabLog log) {
        this.kafka = kafka;
        this.consumerFactory = consumerFactory;
        this.log = log;
    }

    public Map<String, Object> put(String key, String value) throws Exception {
        return KafkaSupport.meta(kafka.send(COMPACTED, key, value).get());
    }

    public Map<String, Object> delete(String key) throws Exception {
        return KafkaSupport.meta(kafka.send(COMPACTED, key, null).get());
    }

    public Map<String, Object> view() {
        return new TreeMap<>(view);
    }

    /** Đọc thô toàn bộ log hiện còn trên broker: sau khi compaction chạy, các bản ghi cũ của cùng key biến mất. */
    public List<Map<String, Object>> raw() {
        List<Map<String, Object>> out = new ArrayList<>();
        try (Consumer<Object, Object> consumer = consumerFactory.createConsumer("lab-compacted-raw-" + UUID.randomUUID(), "raw")) {
            var tp = new TopicPartition(COMPACTED, 0);
            consumer.assign(List.of(tp));
            consumer.seekToBeginning(List.of(tp));
            long end = consumer.endOffsets(List.of(tp)).get(tp);
            long deadline = System.currentTimeMillis() + 5000;
            while (consumer.position(tp) < end && System.currentTimeMillis() < deadline) {
                for (ConsumerRecord<Object, Object> r : consumer.poll(Duration.ofMillis(300))) {
                    Map<String, Object> row = new LinkedHashMap<>();
                    row.put("offset", r.offset());
                    row.put("key", r.key());
                    row.put("value", r.value());
                    out.add(row);
                }
            }
        }
        return out;
    }

    @KafkaListener(id = "k17-compacted", topics = COMPACTED,
            groupId = "lab-compacted-#{T(java.util.UUID).randomUUID()}")
    public void onRecord(ConsumerRecord<String, Object> rec) {
        if (rec.value() == null) {
            view.remove(rec.key());
            log.add("kafka.k17", "tombstone: xoá key %s (offset %d)", rec.key(), rec.offset());
        } else {
            view.put(rec.key(), rec.value());
            log.add("kafka.k17", "%s = %s (offset %d)", rec.key(), rec.value(), rec.offset());
        }
    }
}
