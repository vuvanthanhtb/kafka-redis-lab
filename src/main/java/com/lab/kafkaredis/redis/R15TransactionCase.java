package com.lab.kafkaredis.redis;

import java.util.List;
import java.util.concurrent.CompletableFuture;

import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.RedisOperations;
import org.springframework.data.redis.core.SessionCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import com.lab.kafkaredis.common.Trace;

/**
 * R15 – Transaction MULTI/EXEC và optimistic locking bằng WATCH.
 * <ul>
 *   <li>WATCH key → nếu key bị client khác sửa trước EXEC thì EXEC bị huỷ → thử lại.</li>
 *   <li>Redis KHÔNG rollback: lệnh lỗi lúc chạy trong MULTI không làm các lệnh khác bị huỷ.</li>
 * </ul>
 */
@Component
public class R15TransactionCase {

    private static final String A = "lab:tx:acct:A";
    private static final String B = "lab:tx:acct:B";

    private final StringRedisTemplate redis;

    public R15TransactionCase(StringRedisTemplate redis) {
        this.redis = redis;
    }

    public Trace demo(boolean conflict) {
        var t = new Trace("R15 – MULTI/EXEC + WATCH");
        redis.opsForValue().set(A, "100");
        redis.opsForValue().set(B, "0");
        t.step("SET A 100, SET B 0", "OK");

        int amount = 30;
        for (int attempt = 1; attempt <= 3; attempt++) {
            final int n = attempt;
            List<Object> result = redis.execute(new SessionCallback<List<Object>>() {
                @Override
                @SuppressWarnings("unchecked")
                public <K, V> List<Object> execute(RedisOperations<K, V> operations) throws DataAccessException {
                    var ops = (RedisOperations<String, String>) operations;
                    ops.watch(A);
                    long balance = Long.parseLong(ops.opsForValue().get(A));
                    if (conflict && n == 1) {
                        // client khác (connection khác) sửa A trong lúc ta đang WATCH
                        CompletableFuture.runAsync(() -> redis.opsForValue().increment(A, 5)).join();
                        t.note("lần " + n + ": client khác INCRBY A 5 sau khi ta WATCH");
                    }
                    if (balance < amount) {
                        ops.unwatch();
                        return null;
                    }
                    ops.multi();
                    ops.opsForValue().decrement(A, amount);
                    ops.opsForValue().increment(B, amount);
                    return ops.exec();
                }
            });
            boolean committed = result != null && !result.isEmpty();
            t.step("lần " + attempt + ": WATCH A; MULTI; DECRBY A 30; INCRBY B 30; EXEC",
                    committed ? result : "EXEC bị huỷ (A đã bị sửa) → thử lại");
            if (committed) break;
        }
        t.step("GET A, GET B", List.of(redis.opsForValue().get(A), redis.opsForValue().get(B)));

        t.note("Không có rollback: lệnh lỗi trong MULTI không chặn lệnh khác");
        redis.opsForValue().set("lab:tx:text", "abc");
        redis.delete("lab:tx:after");
        try {
            redis.execute(new SessionCallback<List<Object>>() {
                @Override
                @SuppressWarnings("unchecked")
                public <K, V> List<Object> execute(RedisOperations<K, V> operations) throws DataAccessException {
                    var ops = (RedisOperations<String, String>) operations;
                    ops.multi();
                    ops.opsForValue().increment("lab:tx:text");          // lỗi: không phải số
                    ops.opsForValue().set("lab:tx:after", "vẫn được ghi");
                    return ops.exec();
                }
            });
            t.step("MULTI; INCR lab:tx:text; SET lab:tx:after ...; EXEC", "không lỗi");
        } catch (Exception e) {
            t.step("MULTI; INCR lab:tx:text; SET lab:tx:after ...; EXEC", "lỗi: " + org.springframework.core.NestedExceptionUtils.getMostSpecificCause(e).getMessage());
        }
        t.step("GET lab:tx:after", redis.opsForValue().get("lab:tx:after"));
        return t;
    }
}
