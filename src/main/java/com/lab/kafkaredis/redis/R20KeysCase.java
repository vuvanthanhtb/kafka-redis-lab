package com.lab.kafkaredis.redis;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.springframework.data.redis.core.Cursor;
import org.springframework.data.redis.core.ScanOptions;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

/**
 * R20 – Duyệt và dọn key an toàn: SCAN (theo lô, không chặn server) thay vì KEYS (O(N), chặn Redis),
 * UNLINK (xoá bất đồng bộ) thay vì DEL cho key lớn. Chỉ cho phép pattern bắt đầu bằng "lab:".
 */
@Component
public class R20KeysCase {

    private final StringRedisTemplate redis;

    public R20KeysCase(StringRedisTemplate redis) {
        this.redis = redis;
    }

    public List<Map<String, Object>> scan(String pattern, int limit) {
        guard(pattern);
        List<Map<String, Object>> out = new ArrayList<>();
        try (Cursor<String> cursor = redis.scan(ScanOptions.scanOptions().match(pattern).count(200).build())) {
            while (cursor.hasNext() && out.size() < limit) {
                String key = cursor.next();
                Map<String, Object> row = new LinkedHashMap<>();
                row.put("key", key);
                row.put("type", redis.type(key).code());
                row.put("ttl", redis.getExpire(key));
                out.add(row);
            }
        }
        out.sort((a, b) -> a.get("key").toString().compareTo(b.get("key").toString()));
        return out;
    }

    public Map<String, Object> delete(String pattern) {
        guard(pattern);
        long deleted = 0;
        List<String> batch = new ArrayList<>();
        try (Cursor<String> cursor = redis.scan(ScanOptions.scanOptions().match(pattern).count(500).build())) {
            while (cursor.hasNext()) {
                batch.add(cursor.next());
                if (batch.size() == 500) {
                    deleted += unlink(batch);
                    batch.clear();
                }
            }
        }
        deleted += unlink(batch);
        return Map.of("pattern", pattern, "deleted", deleted);
    }

    private long unlink(List<String> keys) {
        if (keys.isEmpty()) return 0;
        Long n = redis.unlink(keys);
        return n == null ? 0 : n;
    }

    private static void guard(String pattern) {
        if (pattern == null || !pattern.startsWith("lab:")) {
            throw new IllegalArgumentException("pattern phải bắt đầu bằng 'lab:'");
        }
    }
}
