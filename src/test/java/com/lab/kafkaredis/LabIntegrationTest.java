package com.lab.kafkaredis;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import com.lab.kafkaredis.combo.C01IdempotentConsumerCase;
import com.lab.kafkaredis.common.LabLog;
import com.lab.kafkaredis.kafka.K01BasicCase;
import com.lab.kafkaredis.kafka.K08RetryDltCase;
import com.lab.kafkaredis.kafka.K10TransactionCase;
import com.lab.kafkaredis.kafka.K11RequestReplyCase;
import com.lab.kafkaredis.redis.R09CacheCase;
import com.lab.kafkaredis.redis.R11DistributedLockCase;
import com.lab.kafkaredis.redis.R17LuaFlashSaleCase;
import com.redis.testcontainers.RedisContainer;

/** Chạy các case tiêu biểu trên Kafka + Redis thật (Testcontainers, cần Docker). */
@SpringBootTest
@Testcontainers(disabledWithoutDocker = true)
class LabIntegrationTest {

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.1.1");

    @Container
    static final RedisContainer REDIS = new RedisContainer("redis:7.4-alpine");

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry r) {
        r.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        r.add("spring.data.redis.host", REDIS::getRedisHost);
        r.add("spring.data.redis.port", REDIS::getRedisPort);
        // state store riêng cho test, không lẫn với lần chạy trên docker-compose
        r.add("spring.kafka.streams.state-dir",
                () -> System.getProperty("java.io.tmpdir") + "/kafka-redis-lab-test-" + System.nanoTime());
    }

    private static final Duration WAIT = Duration.ofSeconds(30);

    @Autowired LabLog log;
    @Autowired K01BasicCase k01;
    @Autowired K08RetryDltCase k08;
    @Autowired K10TransactionCase k10;
    @Autowired K11RequestReplyCase k11;
    @Autowired R09CacheCase r09;
    @Autowired R11DistributedLockCase r11;
    @Autowired R17LuaFlashSaleCase r17;
    @Autowired C01IdempotentConsumerCase c01;

    @Test
    void kafkaBasicRoundTrip() throws Exception {
        k01.send("xin-chao-test");
        await().atMost(WAIT).until(() -> log.count("kafka.k01", "xin-chao-test") == 1);
    }

    @Test
    void failingMessageEndsInDeadLetterTopic() throws Exception {
        k08.send("fail-it");
        await().atMost(WAIT).until(() -> log.count("kafka.k08.dlt", "fail-it") == 1);
        assertThat(log.count("kafka.k08", "'fail-it'")).isEqualTo(3); // 1 lần gốc + 2 retry
    }

    @Test
    void readCommittedSkipsAbortedTransaction() {
        var aborted = k10.sendInTransaction(true);
        var committed = k10.sendInTransaction(false);
        String abortedId = (String) aborted.get("txId");
        String committedId = (String) committed.get("txId");
        await().atMost(WAIT).until(() -> log.count("kafka.k10.committed", committedId) == 2);
        await().atMost(WAIT).until(() -> log.count("kafka.k10.uncommitted", abortedId) == 2);
        assertThat(log.count("kafka.k10.committed", abortedId)).isZero();
    }

    @Test
    void requestReply() throws Exception {
        Map<String, Object> result = k11.quote("VNM", 3);
        assertThat(result.get("reply").toString()).contains("VNM");
    }

    @Test
    void cacheHitAfterFirstRead() {
        assertThat(r09.find(5).get("source").toString()).startsWith("DATABASE");
        assertThat(r09.find(5).get("source").toString()).startsWith("REDIS");
    }

    @Test
    void distributedLockPreventsLostUpdates() throws Exception {
        assertThat(r11.counterDemo(20, true).get("actual")).isEqualTo(20L);
    }

    @Test
    void luaFlashSaleNeverOversells() throws Exception {
        var result = r17.run(10, 100, true);
        assertThat(result.get("sold")).isEqualTo(10);
        assertThat(result.get("finalStock")).isEqualTo("0");
    }

    @Test
    void idempotentConsumerProcessesDuplicateOnce() {
        c01.send("acc-test", 70, 3);
        await().atMost(WAIT).until(() -> log.count("combo.c01", "BỎ QUA") >= 2);
        assertThat(c01.balances().get("acc-test")).isEqualTo("70");
    }
}
