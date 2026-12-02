package com.lab.kafkaredis.redis;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.stereotype.Component;

/**
 * R12 – Giới hạn tần suất (rate limiting) với 3 thuật toán:
 * <ul>
 *   <li>fixed   – cửa sổ cố định: INCR + EXPIRE. Đơn giản, nhưng có thể gấp đôi ở ranh giới cửa sổ.</li>
 *   <li>sliding – cửa sổ trượt: ZSET lưu thời điểm từng request (Lua, nguyên tử). Chính xác.</li>
 *   <li>bucket  – token bucket: cho phép "bùng nổ" tới capacity, nạp lại đều đặn (Lua).</li>
 * </ul>
 */
@Component
public class R12RateLimitCase {

    public record Decision(boolean allowed, long remaining, String algo) {}

    private final StringRedisTemplate redis;
    @SuppressWarnings("rawtypes")
    private final RedisScript<List> slidingWindow;
    @SuppressWarnings("rawtypes")
    private final RedisScript<List> tokenBucket;

    @SuppressWarnings("rawtypes")
    public R12RateLimitCase(StringRedisTemplate redis,
                            @Qualifier("slidingWindowScript") RedisScript<List> slidingWindow,
                            @Qualifier("tokenBucketScript") RedisScript<List> tokenBucket) {
        this.redis = redis;
        this.slidingWindow = slidingWindow;
        this.tokenBucket = tokenBucket;
    }

    public Decision check(String algo, String user, int limit, int windowSeconds) {
        long now = System.currentTimeMillis();
        return switch (algo) {
            case "fixed" -> {
                long window = now / 1000 / windowSeconds;
                String key = "lab:rl:fixed:" + user + ":" + window;
                Long count = redis.opsForValue().increment(key);
                if (count != null && count == 1) redis.expire(key, Duration.ofSeconds(windowSeconds));
                yield new Decision(count != null && count <= limit, Math.max(0, limit - (count == null ? 0 : count)), algo);
            }
            case "sliding" -> {
                List<?> r = redis.execute(slidingWindow, List.of("lab:rl:sliding:" + user),
                        String.valueOf(now), String.valueOf(windowSeconds * 1000L), String.valueOf(limit),
                        now + "-" + UUID.randomUUID());
                yield new Decision(((Long) r.get(0)) == 1L, (Long) r.get(1), algo);
            }
            case "bucket" -> {
                double rate = (double) limit / windowSeconds;
                List<?> r = redis.execute(tokenBucket, List.of("lab:rl:bucket:" + user),
                        String.valueOf(now), String.valueOf(limit), String.valueOf(rate));
                yield new Decision(((Long) r.get(0)) == 1L, (Long) r.get(1), algo);
            }
            default -> throw new IllegalArgumentException("algo = fixed | sliding | bucket");
        };
    }

    /** Bắn liên tiếp `requests` request, mỗi request cách nhau `gapMs`. */
    public Map<String, Object> burst(String algo, int requests, int limit, int windowSeconds, long gapMs)
            throws InterruptedException {
        String user = "burst-" + UUID.randomUUID().toString().substring(0, 6);
        List<String> timeline = new ArrayList<>();
        int allowed = 0;
        for (int i = 0; i < requests; i++) {
            Decision d = check(algo, user, limit, windowSeconds);
            if (d.allowed()) allowed++;
            timeline.add((i + 1) + ":" + (d.allowed() ? "OK" : "429"));
            if (gapMs > 0) Thread.sleep(gapMs);
        }
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("algo", algo);
        out.put("limit", limit + " / " + windowSeconds + "s");
        out.put("allowed", allowed);
        out.put("rejected", requests - allowed);
        out.put("timeline", timeline);
        return out;
    }
}
