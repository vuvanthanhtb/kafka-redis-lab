package com.lab.kafkaredis.redis;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;

import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

/** R16 – Pipelining: gửi nhiều lệnh không chờ từng phản hồi → giảm round-trip mạng. */
@Component
public class R16PipelineCase {

    private final StringRedisTemplate redis;

    public R16PipelineCase(StringRedisTemplate redis) {
        this.redis = redis;
    }

    public Map<String, Object> compare(int ops) {
        String key1 = "lab:pipe:seq";
        String key2 = "lab:pipe:pipelined";
        redis.delete(java.util.List.of(key1, key2));

        long t1 = System.nanoTime();
        for (int i = 0; i < ops; i++) {
            redis.opsForValue().increment(key1);
        }
        long sequentialMs = (System.nanoTime() - t1) / 1_000_000;

        long t2 = System.nanoTime();
        byte[] k = key2.getBytes(StandardCharsets.UTF_8);
        var results = redis.executePipelined((RedisCallback<Object>) c -> {
            for (int i = 0; i < ops; i++) {
                c.stringCommands().incr(k);
            }
            return null; // kết quả lấy từ executePipelined
        });
        long pipelinedMs = (System.nanoTime() - t2) / 1_000_000;

        Map<String, Object> out = new LinkedHashMap<>();
        out.put("commands", ops);
        out.put("sequentialMs", sequentialMs);
        out.put("pipelinedMs", pipelinedMs);
        out.put("speedup", pipelinedMs == 0 ? "∞" : String.format("x%.1f", (double) sequentialMs / pipelinedMs));
        out.put("lastPipelinedResult", results.getLast());
        out.put("values", Map.of(key1, redis.opsForValue().get(key1), key2, redis.opsForValue().get(key2)));
        return out;
    }
}
