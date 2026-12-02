package com.lab.kafkaredis.redis;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;

import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.stereotype.Component;

import com.lab.kafkaredis.common.Trace;

/**
 * R11 – Khoá phân tán: SET key token NX PX ttl để giành khoá, Lua so token rồi DEL để nhả.
 * <ul>
 *   <li>token ngẫu nhiên: chỉ người giữ mới nhả được khoá.</li>
 *   <li>TTL: tiến trình chết thì khoá tự hết hạn, không kẹt vĩnh viễn.</li>
 * </ul>
 * Production nên dùng Redisson (có watchdog gia hạn, fair lock, RedLock...).
 */
@Component
public class R11DistributedLockCase {

    private final StringRedisTemplate redis;
    private final RedisScript<Long> unlockScript;

    public R11DistributedLockCase(StringRedisTemplate redis, RedisScript<Long> unlockScript) {
        this.redis = redis;
        this.unlockScript = unlockScript;
    }

    public Optional<String> tryLock(String name, Duration ttl, Duration wait) throws InterruptedException {
        String token = UUID.randomUUID().toString();
        long deadline = System.nanoTime() + wait.toNanos();
        do {
            if (Boolean.TRUE.equals(redis.opsForValue().setIfAbsent("lab:lock:" + name, token, ttl))) {
                return Optional.of(token);
            }
            Thread.sleep(ThreadLocalRandom.current().nextInt(2, 10));
        } while (System.nanoTime() < deadline);
        return Optional.empty();
    }

    public boolean unlock(String name, String token) {
        Long r = redis.execute(unlockScript, List.of("lab:lock:" + name), token);
        return r != null && r == 1L;
    }

    /** N worker cùng đọc-sửa-ghi một bộ đếm. Không khoá → mất cập nhật (lost update). */
    public Map<String, Object> counterDemo(int workers, boolean useLock) throws Exception {
        String counter = "lab:counter:shared"; // khác key khoá "lab:lock:counter"
        redis.opsForValue().set(counter, "0");
        redis.delete("lab:lock:counter"); // dọn khoá còn sót từ lần chạy trước
        long start = System.currentTimeMillis();
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> futures = new ArrayList<>();
            for (int i = 0; i < workers; i++) {
                futures.add(pool.submit(() -> {
                    String token = null;
                    if (useLock) {
                        token = tryLock("counter", Duration.ofSeconds(5), Duration.ofSeconds(30))
                                .orElseThrow(() -> new IllegalStateException("không giành được khoá"));
                    }
                    try {
                        long v = Long.parseLong(redis.opsForValue().get(counter));
                        Thread.sleep(3); // "xử lý nghiệp vụ"
                        redis.opsForValue().set(counter, String.valueOf(v + 1));
                    } finally {
                        if (token != null) unlock("counter", token);
                    }
                    return null;
                }));
            }
            for (Future<?> f : futures) f.get();
        }
        long actual = Long.parseLong(redis.opsForValue().get(counter));
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("useLock", useLock);
        out.put("expected", workers);
        out.put("actual", actual);
        out.put("lostUpdates", workers - actual);
        out.put("elapsedMs", System.currentTimeMillis() - start);
        return out;
    }

    public Trace safetyDemo() throws InterruptedException {
        var t = new Trace("R11 – an toàn của khoá");
        redis.delete("lab:lock:order-42");
        String a = t.step("A: SET lab:lock:order-42 <tokenA> NX PX 1500",
                tryLock("order-42", Duration.ofMillis(1500), Duration.ZERO).orElse(null));
        t.step("B: SET lab:lock:order-42 <tokenB> NX (A đang giữ)",
                tryLock("order-42", Duration.ofSeconds(5), Duration.ZERO).isPresent());
        t.step("B: unlock bằng token sai → Lua không xoá", unlock("order-42", "token-cua-B"));
        t.step("PTTL lab:lock:order-42", redis.getExpire("lab:lock:order-42", java.util.concurrent.TimeUnit.MILLISECONDS));
        t.note("A bị treo, không nhả khoá… chờ TTL hết hạn");
        Thread.sleep(1600);
        String b = t.step("B: thử lại sau 1.6s", tryLock("order-42", Duration.ofSeconds(5), Duration.ZERO).orElse(null));
        t.step("A tỉnh dậy, unlock bằng tokenA → KHÔNG xoá khoá của B", unlock("order-42", a));
        t.step("B: unlock bằng tokenB", unlock("order-42", b));
        return t;
    }
}
