package com.lab.kafkaredis.redis;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import com.lab.kafkaredis.common.Trace;

/** R02 – Hash: object nhiều field, cập nhật từng field, HINCRBY, TTL theo từng field (Redis 7.4+). */
@Component
public class R02HashCase {

    private final StringRedisTemplate redis;

    public R02HashCase(StringRedisTemplate redis) {
        this.redis = redis;
    }

    public Trace demo() {
        var t = new Trace("R02 – Hash");
        var ops = redis.<String, String>opsForHash();
        String key = "lab:hash:user:1";
        redis.delete(key);

        ops.putAll(key, Map.of("name", "An", "email", "an@example.com", "points", "0"));
        t.step("HSET " + key + " name An email an@example.com points 0", "OK");
        t.step("HGET " + key + " name", ops.get(key, "name"));
        t.step("HMGET " + key + " name email phone", ops.multiGet(key, List.of("name", "email", "phone")));
        t.step("HINCRBY " + key + " points 10", ops.increment(key, "points", 10));
        t.step("HSETNX " + key + " name Bình", ops.putIfAbsent(key, "name", "Bình"));
        t.step("HEXISTS " + key + " email", ops.hasKey(key, "email"));
        t.step("HDEL " + key + " email", ops.delete(key, "email"));
        t.step("HKEYS " + key, ops.keys(key));
        t.step("HLEN " + key, ops.size(key));
        t.step("HGETALL " + key, new TreeMap<>(ops.entries(key)));

        t.note("Redis 7.4+: TTL cho TỪNG field (vd. mã OTP trong hash user)");
        ops.put(key, "otp", "123456");
        try {
            t.step("HEXPIRE " + key + " 30 FIELDS 1 otp", ops.expire(key, Duration.ofSeconds(30), List.of("otp")).allOk());
            t.step("HTTL " + key + " FIELDS 1 otp", ops.getTimeToLive(key, List.of("otp")).ttlOf("otp"));
        } catch (Exception e) {
            t.step("HEXPIRE (cần Redis 7.4+)", e.getMessage());
        }
        return t;
    }
}
