package com.lab.kafkaredis.kafka;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.springframework.kafka.support.SendResult;

final class KafkaSupport {

    private KafkaSupport() {}

    static Map<String, Object> meta(SendResult<?, ?> result) {
        var md = result.getRecordMetadata();
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("topic", md.topic());
        out.put("partition", md.partition());
        out.put("offset", md.offset());
        out.put("timestamp", md.timestamp());
        out.put("key", result.getProducerRecord().key());
        return out;
    }

    /** Header dạng chuỗi (bỏ qua header kỹ thuật __TypeId__...). */
    static Map<String, String> headers(ConsumerRecord<?, ?> rec) {
        Map<String, String> out = new LinkedHashMap<>();
        for (Header h : rec.headers()) {
            if (!h.key().startsWith("__")) {
                out.put(h.key(), h.value() == null ? null : new String(h.value(), StandardCharsets.UTF_8));
            }
        }
        return out;
    }

    static String header(ConsumerRecord<?, ?> rec, String name) {
        Header h = rec.headers().lastHeader(name);
        return h == null || h.value() == null ? null : new String(h.value(), StandardCharsets.UTF_8);
    }
}
