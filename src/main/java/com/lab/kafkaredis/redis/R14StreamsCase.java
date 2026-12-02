package com.lab.kafkaredis.redis;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.springframework.context.SmartLifecycle;
import org.springframework.data.domain.Range;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.connection.RedisStreamCommands.XAddOptions;
import org.springframework.data.redis.connection.stream.Consumer;
import org.springframework.data.redis.connection.stream.MapRecord;
import org.springframework.data.redis.connection.stream.PendingMessage;
import org.springframework.data.redis.connection.stream.ReadOffset;
import org.springframework.data.redis.connection.stream.RecordId;
import org.springframework.data.redis.connection.stream.StreamOffset;
import org.springframework.data.redis.connection.stream.StreamRecords;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.serializer.RedisSerializer;
import org.springframework.data.redis.stream.StreamMessageListenerContainer;
import org.springframework.data.redis.stream.StreamMessageListenerContainer.StreamMessageListenerContainerOptions;
import org.springframework.data.redis.stream.StreamMessageListenerContainer.StreamReadRequest;
import org.springframework.stereotype.Component;

import com.lab.kafkaredis.common.LabLog;

/**
 * R14 – Redis Streams: log bền vững + consumer group (giống Kafka thu nhỏ).
 * <ul>
 *   <li>XADD với MAXLEN ~ 1000 để giới hạn độ dài.</li>
 *   <li>Consumer group "order-workers", consumer "worker-1" đọc bằng XREADGROUP, tự XACK.</li>
 *   <li>Message chứa "fail" không được ACK → nằm trong Pending Entries List (PEL).</li>
 *   <li>XPENDING + XCLAIM: "worker-2" nhận lại message bị treo quá lâu và xử lý.</li>
 * </ul>
 */
@Component
public class R14StreamsCase implements SmartLifecycle {

    static final String STREAM = "lab:stream:orders";
    static final String GROUP = "order-workers";

    private final StringRedisTemplate redis;
    private final LabLog log;
    private final StreamMessageListenerContainer<String, MapRecord<String, String, String>> container;
    private volatile boolean running;

    public R14StreamsCase(StringRedisTemplate redis, RedisConnectionFactory cf, LabLog log) {
        this.redis = redis;
        this.log = log;
        this.container = StreamMessageListenerContainer.create(cf,
                StreamMessageListenerContainerOptions.builder()
                        .pollTimeout(Duration.ofSeconds(1))
                        .batchSize(10)
                        .serializer(RedisSerializer.string())
                        .build());
    }

    private void ensureGroup() {
        try {
            redis.execute((RedisCallback<String>) c -> c.streamCommands()
                    .xGroupCreate(STREAM.getBytes(), GROUP, ReadOffset.from("0-0"), true));
        } catch (Exception e) {
            // BUSYGROUP: group đã tồn tại
        }
    }

    @Override
    public void start() {
        ensureGroup();
        StreamReadRequest<String> request = StreamReadRequest.builder(StreamOffset.create(STREAM, ReadOffset.lastConsumed()))
                .consumer(Consumer.from(GROUP, "worker-1"))
                .autoAcknowledge(false)
                .cancelOnError(t -> false)
                .errorHandler(t -> {
                    if (String.valueOf(t.getMessage()).contains("NOGROUP")) ensureGroup(); // stream bị xoá
                })
                .build();
        container.register(request, this::onMessage);
        container.start();
        running = true;
    }

    @Override
    public void stop() {
        container.stop();
        running = false;
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    void onMessage(MapRecord<String, String, String> record) {
        Map<String, String> body = record.getValue();
        if (body.getOrDefault("note", "").contains("fail")) {
            log.add("redis.r14", "worker-1 lỗi khi xử lý %s %s → KHÔNG ack (nằm trong PEL)", record.getId(), body);
            return;
        }
        redis.opsForStream().acknowledge(STREAM, GROUP, record.getId());
        log.add("redis.r14", "worker-1 xử lý %s %s → XACK", record.getId(), body);
    }

    public Map<String, Object> add(String orderId, String note) {
        RecordId id = redis.opsForStream().add(
                StreamRecords.newRecord().in(STREAM).ofMap(Map.of("orderId", orderId, "note", note)),
                XAddOptions.maxlen(1000).approximateTrimming(true));
        return Map.of("id", id.getValue());
    }

    public Map<String, Object> info() {
        var ops = redis.opsForStream();
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("XLEN", ops.size(STREAM));
        out.put("XRANGE (5 mới nhất)", ops.reverseRange(STREAM, Range.unbounded(),
                        org.springframework.data.redis.connection.Limit.limit().count(5))
                .stream().map(r -> r.getId().getValue() + " " + r.getValue()).toList());
        var groups = new ArrayList<Map<String, Object>>();
        ops.groups(STREAM).forEach(g -> groups.add(Map.of("name", g.groupName(), "consumers", g.consumerCount(),
                "pending", g.pendingCount(), "lastDelivered", g.lastDeliveredId())));
        out.put("XINFO GROUPS", groups);
        out.put("XPENDING", pending().stream()
                .map(p -> p.getIdAsString() + " consumer=" + p.getConsumerName() + " idle=" + p.getElapsedTimeSinceLastDelivery().toMillis()
                        + "ms deliveries=" + p.getTotalDeliveryCount())
                .toList());
        return out;
    }

    private List<PendingMessage> pending() {
        List<PendingMessage> out = new ArrayList<>();
        redis.opsForStream().pending(STREAM, GROUP, Range.unbounded(), 100).forEach(out::add);
        return out;
    }

    /** worker-2 nhận lại (XCLAIM) message pending lâu hơn minIdle rồi xử lý + ACK. */
    public Map<String, Object> claim(long minIdleMs) {
        RecordId[] ids = pending().stream()
                .filter(p -> p.getElapsedTimeSinceLastDelivery().toMillis() >= minIdleMs)
                .map(PendingMessage::getId).toArray(RecordId[]::new);
        List<String> recovered = new ArrayList<>();
        if (ids.length > 0) {
            for (MapRecord<String, Object, Object> r : redis.opsForStream()
                    .claim(STREAM, GROUP, "worker-2", Duration.ofMillis(minIdleMs), ids)) {
                redis.opsForStream().acknowledge(STREAM, GROUP, r.getId());
                recovered.add(r.getId().getValue() + " " + r.getValue());
                log.add("redis.r14", "worker-2 XCLAIM %s %s → xử lý lại → XACK", r.getId(), r.getValue());
            }
        }
        return Map.of("claimed", recovered);
    }
}
