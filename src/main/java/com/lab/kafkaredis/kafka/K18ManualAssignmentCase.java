package com.lab.kafkaredis.kafka;

import static com.lab.kafkaredis.kafka.KafkaTopics.ORDERS;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.PartitionOffset;
import org.springframework.kafka.annotation.TopicPartition;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

import com.lab.kafkaredis.common.LabLog;
import com.lab.kafkaredis.kafka.model.OrderEvent;

/**
 * K18 – Gán partition thủ công (không rebalance theo group): chỉ đọc partition 0 của lab.orders,
 * luôn bắt đầu từ offset 0. autoStartup=false → bật bằng
 * {@code POST /api/kafka/containers/k18-partition0/start}.
 */
@Component
public class K18ManualAssignmentCase {

    private final LabLog log;

    public K18ManualAssignmentCase(LabLog log) {
        this.log = log;
    }

    @KafkaListener(id = "k18-partition0", groupId = "lab-orders-p0", autoStartup = "false",
            topicPartitions = @TopicPartition(topic = ORDERS,
                    partitionOffsets = @PartitionOffset(partition = "0", initialOffset = "0")))
    public void onOrder(OrderEvent order, @Header(KafkaHeaders.OFFSET) long offset) {
        log.add("kafka.k18", "partition 0 offset %d: %s seq=%d", offset, order.customerId(), order.seq());
    }
}
