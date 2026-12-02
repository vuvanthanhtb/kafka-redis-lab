package com.lab.kafkaredis.kafka;

import static com.lab.kafkaredis.kafka.KafkaTopics.BATCH;

import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import com.lab.kafkaredis.common.LabLog;

/** K06 – Batch listener: nhận cả lô bản ghi của một lần poll (tối đa max.poll.records). */
@Component
public class K06BatchCase {

    private final KafkaTemplate<String, Object> kafka;
    private final LabLog log;

    public K06BatchCase(KafkaTemplate<String, Object> kafka, LabLog log) {
        this.kafka = kafka;
        this.log = log;
    }

    public Map<String, Object> send(int count) {
        for (int i = 0; i < count; i++) {
            kafka.send(BATCH, "k" + i, "item-" + i);
        }
        kafka.flush();
        return Map.of("sent", count);
    }

    @KafkaListener(id = "k06-batch", topics = BATCH, groupId = "lab-batch", batch = "true",
            properties = {"max.poll.records=50", "fetch.min.bytes=10000", "fetch.max.wait.ms=300"})
    public void onBatch(List<ConsumerRecord<String, Object>> records) {
        Map<Integer, Long> perPartition = records.stream()
                .collect(Collectors.groupingBy(ConsumerRecord::partition, TreeMap::new, Collectors.counting()));
        log.add("kafka.k06", "lô %d bản ghi, theo partition %s", records.size(), perPartition);
    }
}
