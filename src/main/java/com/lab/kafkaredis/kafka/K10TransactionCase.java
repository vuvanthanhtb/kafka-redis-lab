package com.lab.kafkaredis.kafka;

import static com.lab.kafkaredis.kafka.KafkaTopics.TX;
import static com.lab.kafkaredis.kafka.KafkaTopics.TX_IN;
import static com.lab.kafkaredis.kafka.KafkaTopics.TX_OUT;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

import com.lab.kafkaredis.common.LabLog;

/**
 * K10 – Transaction.
 * <ol>
 *   <li>Producer transaction: nhiều message được commit hoặc huỷ cùng nhau.
 *       Consumer read_committed chỉ thấy transaction đã commit; read_uncommitted thấy cả bản bị abort.</li>
 *   <li>Exactly-once consume → process → produce: listener trên container có KafkaTransactionManager,
 *       message gửi đi và offset đã đọc được commit trong cùng một transaction.</li>
 * </ol>
 */
@Component
public class K10TransactionCase {

    private final KafkaTemplate<String, Object> kafka;
    private final KafkaTemplate<String, Object> txKafka;
    private final LabLog log;

    public K10TransactionCase(KafkaTemplate<String, Object> kafka,
                              @Qualifier("txKafkaTemplate") KafkaTemplate<String, Object> txKafka,
                              LabLog log) {
        this.kafka = kafka;
        this.txKafka = txKafka;
        this.log = log;
    }

    public Map<String, Object> sendInTransaction(boolean fail) {
        String id = UUID.randomUUID().toString().substring(0, 6);
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("txId", id);
        try {
            txKafka.executeInTransaction(t -> {
                t.send(TX, id, "tx " + id + " – bước 1");
                t.send(TX, id, "tx " + id + " – bước 2");
                t.flush(); // đẩy bản ghi lên broker trước, để thấy rõ chúng bị đánh dấu ABORT
                if (fail) throw new IllegalStateException("lỗi giữa transaction");
                return null;
            });
            out.put("status", "COMMITTED");
        } catch (Exception e) {
            out.put("status", "ABORTED");
            out.put("reason", e.getMessage());
        }
        out.put("expect", "read_committed " + (fail ? "KHÔNG thấy" : "thấy") + " 2 message; read_uncommitted luôn thấy");
        return out;
    }

    @KafkaListener(id = "k10-read-committed", topics = TX, groupId = "lab-tx-committed",
            properties = "isolation.level=read_committed")
    public void readCommitted(String msg) {
        log.add("kafka.k10.committed", "read_committed: %s", msg);
    }

    @KafkaListener(id = "k10-read-uncommitted", topics = TX, groupId = "lab-tx-uncommitted",
            properties = "isolation.level=read_uncommitted")
    public void readUncommitted(String msg) {
        log.add("kafka.k10.uncommitted", "read_uncommitted: %s", msg);
    }

    // ───────────── exactly-once: consume → process → produce ─────────────

    public Map<String, Object> sendForEos(String text) throws Exception {
        return KafkaSupport.meta(kafka.send(TX_IN, text).get());
    }

    @KafkaListener(id = "k10-eos", topics = TX_IN, groupId = "lab-tx-eos", containerFactory = "eosFactory",
            properties = "isolation.level=read_committed")
    public void process(String text, @Header(KafkaHeaders.OFFSET) long offset) {
        // txKafka dùng chung producer factory với KafkaTransactionManager → tham gia transaction của container
        txKafka.send(TX_OUT, text.toUpperCase());
        log.add("kafka.k10.eos", "offset %d: đã gửi '%s' trong transaction", offset, text.toUpperCase());
        if (text.contains("boom")) {
            throw new IllegalStateException("lỗi sau khi gửi → rollback, message ra bị huỷ");
        }
    }

    @KafkaListener(id = "k10-eos-out", topics = TX_OUT, groupId = "lab-tx-out",
            properties = "isolation.level=read_committed")
    public void output(String text) {
        log.add("kafka.k10.out", "output đã commit: %s", text);
    }
}
