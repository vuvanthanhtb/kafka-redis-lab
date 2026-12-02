package com.lab.kafkaredis.kafka;

import static com.lab.kafkaredis.kafka.KafkaTopics.REPLAY;

import java.util.Map;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.AbstractConsumerSeekAware;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

import com.lab.kafkaredis.common.LabLog;

/**
 * K14 – Đọc lại (replay) bằng seek: về đầu topic, về một timestamp, hoặc một offset cụ thể.
 * Dùng khi cần xử lý lại dữ liệu sau khi sửa bug. (Pause/resume/stop/start container
 * xem KafkaLabController → /api/kafka/containers.)
 */
@Component
public class K14ReplayCase extends AbstractConsumerSeekAware {

    private final KafkaTemplate<String, Object> kafka;
    private final LabLog log;

    public K14ReplayCase(KafkaTemplate<String, Object> kafka, LabLog log) {
        this.kafka = kafka;
        this.log = log;
    }

    public Map<String, Object> send(int count) {
        for (int i = 0; i < count; i++) {
            kafka.send(REPLAY, "event-" + i);
        }
        kafka.flush();
        return Map.of("sent", count);
    }

    public Map<String, Object> replay(String from, Long value) {
        switch (from) {
            case "beginning" -> seekToBeginning();
            case "end" -> seekToEnd();
            case "timestamp" -> seekToTimestamp(require(value));
            case "offset" -> getTopicsAndCallbacks().forEach((tp, callbacks) ->
                    callbacks.forEach(cb -> cb.seek(tp.topic(), tp.partition(), require(value))));
            default -> throw new IllegalArgumentException("from = beginning | end | timestamp | offset");
        }
        return Map.of("seek", from, "value", value == null ? "-" : value,
                "assigned", getTopicsAndCallbacks().keySet().toString());
    }

    private static long require(Long v) {
        if (v == null) throw new IllegalArgumentException("thiếu tham số value");
        return v;
    }

    @KafkaListener(id = "k14-replay", topics = REPLAY, groupId = "lab-replay")
    public void onEvent(String event, @Header(KafkaHeaders.OFFSET) long offset) {
        log.add("kafka.k14", "offset %d: %s", offset, event);
    }
}
