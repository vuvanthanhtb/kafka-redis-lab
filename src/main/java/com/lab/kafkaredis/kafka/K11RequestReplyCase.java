package com.lab.kafkaredis.kafka;

import static com.lab.kafkaredis.kafka.KafkaTopics.RPC_REQUEST;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.requestreply.ReplyingKafkaTemplate;
import org.springframework.messaging.handler.annotation.SendTo;
import org.springframework.stereotype.Component;

import com.lab.kafkaredis.common.LabLog;
import com.lab.kafkaredis.kafka.model.QuoteReply;
import com.lab.kafkaredis.kafka.model.QuoteRequest;

/**
 * K11 – Request/Reply đồng bộ qua Kafka (ReplyingKafkaTemplate + @SendTo).
 * Template gắn header REPLY_TOPIC và CORRELATION_ID; server trả lời vào lab.rpc.reply.
 */
@Component
public class K11RequestReplyCase {

    private final ReplyingKafkaTemplate<String, Object, Object> replying;
    private final LabLog log;

    public K11RequestReplyCase(ReplyingKafkaTemplate<String, Object, Object> replying, LabLog log) {
        this.replying = replying;
        this.log = log;
    }

    public Map<String, Object> quote(String symbol, int quantity) throws Exception {
        long start = System.currentTimeMillis();
        var request = new ProducerRecord<String, Object>(RPC_REQUEST, symbol, new QuoteRequest(symbol, quantity));
        var reply = replying.sendAndReceive(request).get(10, TimeUnit.SECONDS);
        return Map.of("reply", reply.value(), "roundTripMs", System.currentTimeMillis() - start);
    }

    @KafkaListener(id = "k11-rpc-server", topics = RPC_REQUEST, groupId = "lab-rpc-server")
    @SendTo // không ghi topic → dùng header REPLY_TOPIC do client gửi kèm
    public QuoteReply handle(QuoteRequest request) {
        BigDecimal unit = BigDecimal.valueOf(Math.abs(request.symbol().hashCode() % 90_000) + 10_000, 2);
        BigDecimal total = unit.multiply(BigDecimal.valueOf(request.quantity())).setScale(2, RoundingMode.HALF_UP);
        log.add("kafka.k11", "server báo giá %s x%d = %s", request.symbol(), request.quantity(), total);
        return new QuoteReply(request.symbol(), request.quantity(), unit, total, Thread.currentThread().getName());
    }
}
