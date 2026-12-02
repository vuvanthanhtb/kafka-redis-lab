package com.lab.kafkaredis.combo;

import static com.lab.kafkaredis.kafka.KafkaTopics.PAGEVIEWS;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;

import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ZSetOperations.TypedTuple;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import com.lab.kafkaredis.common.LabLog;
import com.lab.kafkaredis.kafka.model.PageView;

/**
 * C03 – Phân tích thời gian thực: Kafka nhận luồng page view, batch listener gom lô rồi ghi vào Redis
 * bằng pipeline: ZINCRBY (trang hot) + PFADD (unique visitor theo trang).
 */
@Component
public class C03RealtimeAnalyticsCase {

    private static final String TRENDING = "lab:analytics:pageviews";
    private static final String[] PAGES = {"/home", "/products", "/cart", "/checkout", "/blog", "/about"};
    private static final int[] WEIGHTS = {40, 25, 15, 8, 8, 4};

    private final KafkaTemplate<String, Object> kafka;
    private final StringRedisTemplate redis;
    private final LabLog log;

    public C03RealtimeAnalyticsCase(KafkaTemplate<String, Object> kafka, StringRedisTemplate redis, LabLog log) {
        this.kafka = kafka;
        this.redis = redis;
        this.log = log;
    }

    public Map<String, Object> simulate(int count, int visitors) {
        var rnd = ThreadLocalRandom.current();
        for (int i = 0; i < count; i++) {
            int r = rnd.nextInt(100);
            int idx = 0;
            while (r >= WEIGHTS[idx]) r -= WEIGHTS[idx++];
            var view = new PageView(PAGES[idx], "v" + rnd.nextInt(visitors));
            kafka.send(PAGEVIEWS, view.page(), view);
        }
        kafka.flush();
        return Map.of("sent", count);
    }

    public List<Map<String, Object>> trending(int top) {
        List<Map<String, Object>> out = new ArrayList<>();
        var tuples = redis.opsForZSet().reverseRangeWithScores(TRENDING, 0, top - 1);
        if (tuples != null) {
            for (TypedTuple<String> t : tuples) {
                out.add(Map.of("page", t.getValue(), "views", t.getScore().longValue(),
                        "uniqueVisitors", redis.opsForHyperLogLog().size("lab:analytics:uv:" + t.getValue())));
            }
        }
        return out;
    }

    @KafkaListener(id = "c03-analytics", topics = PAGEVIEWS, groupId = "lab-analytics", batch = "true")
    public void onBatch(List<PageView> views) {
        redis.executePipelined((RedisCallback<Object>) c -> {
            byte[] trending = TRENDING.getBytes(StandardCharsets.UTF_8);
            for (PageView v : views) {
                c.zSetCommands().zIncrBy(trending, 1, v.page().getBytes(StandardCharsets.UTF_8));
                c.hyperLogLogCommands().pfAdd(("lab:analytics:uv:" + v.page()).getBytes(StandardCharsets.UTF_8),
                        v.visitorId().getBytes(StandardCharsets.UTF_8));
            }
            return null;
        });
        log.add("combo.c03", "ghi lô %d page view vào Redis bằng 1 pipeline", views.size());
    }
}
