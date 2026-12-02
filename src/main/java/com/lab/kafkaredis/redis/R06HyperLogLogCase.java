package com.lab.kafkaredis.redis;

import java.util.ArrayList;
import java.util.List;

import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import com.lab.kafkaredis.common.Trace;

/**
 * R06 – HyperLogLog: đếm số phần tử khác nhau (unique visitors) xấp xỉ, sai số ~0.81%,
 * bộ nhớ cố định ~12KB bất kể bao nhiêu phần tử. So sánh với Set đếm chính xác.
 */
@Component
public class R06HyperLogLogCase {

    private final StringRedisTemplate redis;

    public R06HyperLogLogCase(StringRedisTemplate redis) {
        this.redis = redis;
    }

    public Trace demo(int uniqueVisitors) {
        var t = new Trace("R06 – HyperLogLog");
        var hll = redis.opsForHyperLogLog();
        List<String> keys = List.of("lab:hll:day1", "lab:hll:day2", "lab:hll:week", "lab:hll:exact-set");
        redis.delete(keys);

        // ngày 1: visitor 0..(0.75N), ngày 2: visitor (0.25N)..N  → giao nhau 50%
        int n = uniqueVisitors;
        addRange("lab:hll:day1", 0, n * 3 / 4);
        addRange("lab:hll:day2", n / 4, n);
        t.note("Ngày 1 có " + (n * 3 / 4) + " visitor, ngày 2 có " + (n - n / 4) + ", tổng khác nhau = " + n);
        t.step("PFCOUNT lab:hll:day1", hll.size("lab:hll:day1"));
        t.step("PFCOUNT lab:hll:day2", hll.size("lab:hll:day2"));
        t.step("PFMERGE lab:hll:week day1 day2 → PFCOUNT", hll.union("lab:hll:week", "lab:hll:day1", "lab:hll:day2"));
        long approx = hll.size("lab:hll:week");
        t.step("Sai số so với " + n, String.format("%.2f%%", Math.abs(approx - n) * 100.0 / n));

        for (int from = 0; from < n; from += 1000) {
            List<String> chunk = ids(from, Math.min(n, from + 1000));
            redis.opsForSet().add("lab:hll:exact-set", chunk.toArray(String[]::new));
        }
        t.step("MEMORY USAGE lab:hll:week (bytes)", memory("lab:hll:week"));
        t.step("MEMORY USAGE lab:hll:exact-set (Set chính xác, bytes)", memory("lab:hll:exact-set"));
        return t;
    }

    private void addRange(String key, int from, int to) {
        for (int i = from; i < to; i += 1000) {
            redis.opsForHyperLogLog().add(key, ids(i, Math.min(to, i + 1000)).toArray(String[]::new));
        }
    }

    private static List<String> ids(int from, int to) {
        List<String> out = new ArrayList<>(to - from);
        for (int i = from; i < to; i++) out.add("visitor-" + i);
        return out;
    }

    private static final RedisScript<Long> MEMORY_USAGE =
            RedisScript.of("return redis.call('MEMORY', 'USAGE', KEYS[1])", Long.class);

    Long memory(String key) {
        return redis.execute(MEMORY_USAGE, List.of(key));
    }
}
