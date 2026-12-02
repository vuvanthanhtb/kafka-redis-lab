package com.lab.kafkaredis.kafka;

import static com.lab.kafkaredis.kafka.KafkaTopics.RETRY;
import static com.lab.kafkaredis.kafka.KafkaTopics.RETRY_DLT;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

import com.lab.kafkaredis.common.LabLog;

/**
 * K08 – Retry chặn (blocking) + Dead Letter Topic với DefaultErrorHandler (xem KafkaConfig#labErrorHandler).
 * <ul>
 *   <li>"ok..."      → xử lý thành công</li>
 *   <li>"flaky..."   → lỗi lần đầu, retry lần 2 thành công</li>
 *   <li>"fail..."    → lỗi mọi lần: 1 lần gốc + 2 retry → lab.retry.DLT</li>
 *   <li>"invalid..." → IllegalArgumentException (không retry) → DLT ngay</li>
 *   <li>poison pill  → bytes không phải JSON → DeserializationException → DLT ngay</li>
 * </ul>
 * Lưu ý: retry chặn giữ partition lại trong lúc chờ, message phía sau phải đợi.
 */
@Component
public class K08RetryDltCase {

    private final KafkaTemplate<String, Object> kafka;
    private final KafkaTemplate<String, Object> rawKafka;
    private final LabLog log;
    private final Map<Long, Integer> attempts = new ConcurrentHashMap<>();

    public K08RetryDltCase(KafkaTemplate<String, Object> kafka,
                           @Qualifier("stringKafkaTemplate") KafkaTemplate<String, Object> rawKafka,
                           LabLog log) {
        this.kafka = kafka;
        this.rawKafka = rawKafka;
        this.log = log;
    }

    public Map<String, Object> send(String message) throws Exception {
        return KafkaSupport.meta(kafka.send(RETRY, message).get());
    }

    /** Gửi chuỗi không phải JSON, không có header kiểu → consumer không deserialize được. */
    public Map<String, Object> sendPoisonPill() throws Exception {
        return KafkaSupport.meta(rawKafka.send(RETRY, "{this is not json").get());
    }

    @KafkaListener(id = "k08-retry", topics = RETRY, groupId = "lab-retry")
    public void onMessage(String message, @Header(KafkaHeaders.OFFSET) long offset) {
        int attempt = attempts.merge(offset, 1, Integer::sum);
        log.add("kafka.k08", "offset %d lần %d: '%s'", offset, attempt, message);
        if (message.startsWith("invalid")) {
            throw new IllegalArgumentException("dữ liệu không hợp lệ, retry vô ích");
        }
        if (message.startsWith("fail") || (message.startsWith("flaky") && attempt < 2)) {
            throw new IllegalStateException("lỗi tạm thời ở lần " + attempt);
        }
        log.add("kafka.k08", "offset %d xử lý THÀNH CÔNG sau %d lần", offset, attempt);
    }

    /** Đọc DLT bằng StringDeserializer để xem được cả bản ghi hỏng. */
    @KafkaListener(id = "k08-dlt", topics = RETRY_DLT, groupId = "lab-retry-dlt",
            properties = "value.deserializer=org.apache.kafka.common.serialization.StringDeserializer")
    public void onDeadLetter(ConsumerRecord<String, String> rec) {
        String cause = KafkaSupport.header(rec, KafkaHeaders.DLT_EXCEPTION_CAUSE_FQCN);
        String message = String.valueOf(KafkaSupport.header(rec, KafkaHeaders.DLT_EXCEPTION_MESSAGE));
        log.add("kafka.k08.dlt", "DLT nhận '%s' | exception=%s | message=%s",
                rec.value(),
                cause != null ? cause : KafkaSupport.header(rec, KafkaHeaders.DLT_EXCEPTION_FQCN),
                message.substring(message.lastIndexOf("; ") + 1).trim());
    }
}
