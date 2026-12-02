package com.lab.kafkaredis.kafka;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Function;
import java.util.stream.Collectors;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ListGroupsOptions;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.TopicPartition;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.stereotype.Component;

/** K16 – Quản trị: liệt kê/tạo topic, xem consumer group và độ trễ (lag). */
@Component
public class K16AdminCase {

    private final KafkaAdmin kafkaAdmin;

    public K16AdminCase(KafkaAdmin kafkaAdmin) {
        this.kafkaAdmin = kafkaAdmin;
    }

    private Admin admin() {
        return Admin.create(kafkaAdmin.getConfigurationProperties());
    }

    public List<Map<String, Object>> topics() throws Exception {
        try (Admin admin = admin()) {
            var names = admin.listTopics().names().get();
            Map<String, TopicDescription> desc = new TreeMap<>(admin.describeTopics(names).allTopicNames().get());
            List<Map<String, Object>> out = new ArrayList<>();
            desc.forEach((name, d) -> out.add(Map.of(
                    "name", name,
                    "partitions", d.partitions().size(),
                    "replicas", d.partitions().getFirst().replicas().size())));
            return out;
        }
    }

    public Map<String, Object> createTopic(String name, int partitions) {
        // tạo mới, hoặc TĂNG số partition nếu topic đã tồn tại (Kafka không cho giảm)
        kafkaAdmin.createOrModifyTopics(TopicBuilder.name(name).partitions(partitions).build());
        return Map.of("topic", name, "partitions", kafkaAdmin.describeTopics(name).get(name).partitions().size());
    }

    public List<Map<String, Object>> groups() throws Exception {
        try (Admin admin = admin()) {
            return admin.listGroups(ListGroupsOptions.forConsumerGroups()).all().get().stream()
                    .map(g -> Map.<String, Object>of("groupId", g.groupId(),
                            "state", g.groupState().map(Object::toString).orElse("?")))
                    .sorted((a, b) -> a.get("groupId").toString().compareTo(b.get("groupId").toString()))
                    .toList();
        }
    }

    /** lag = offset cuối của partition − offset group đã commit. */
    public Map<String, Object> lag(String groupId) throws Exception {
        try (Admin admin = admin()) {
            var committed = admin.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata().get();
            var latest = admin.listOffsets(committed.keySet().stream()
                    .collect(Collectors.toMap(Function.identity(), tp -> OffsetSpec.latest()))).all().get();
            Map<String, Object> partitions = new TreeMap<>();
            long total = 0;
            for (TopicPartition tp : committed.keySet()) {
                long end = latest.get(tp).offset();
                long done = committed.get(tp) == null ? 0 : committed.get(tp).offset();
                total += end - done;
                partitions.put(tp.toString(), Map.of("committed", done, "end", end, "lag", end - done));
            }
            Map<String, Object> out = new LinkedHashMap<>();
            out.put("group", groupId);
            out.put("totalLag", total);
            out.put("partitions", partitions);
            return out;
        }
    }
}
