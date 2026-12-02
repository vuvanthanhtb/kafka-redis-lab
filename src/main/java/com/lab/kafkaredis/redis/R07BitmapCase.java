package com.lab.kafkaredis.redis;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Random;

import org.springframework.data.redis.connection.RedisStringCommands.BitOperation;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import com.lab.kafkaredis.common.Trace;

/**
 * R07 – Bitmap: mỗi user 1 bit (offset = userId). Điểm danh hằng ngày cho 10.000 user
 * chỉ tốn ~1.2KB/ngày; BITOP AND/OR để tìm user hoạt động mọi ngày / ít nhất một ngày.
 */
@Component
public class R07BitmapCase {

    private final StringRedisTemplate redis;

    public R07BitmapCase(StringRedisTemplate redis) {
        this.redis = redis;
    }

    public Trace demo() {
        var t = new Trace("R07 – Bitmap");
        List<String> days = List.of("lab:bitmap:checkin:d1", "lab:bitmap:checkin:d2", "lab:bitmap:checkin:d3");
        redis.delete(days);
        redis.delete(List.of("lab:bitmap:all3", "lab:bitmap:any"));
        var rnd = new Random(7);
        // Dựng sẵn bitmap trong Java rồi SET một lần mỗi ngày (thay vì ~6.000 lệnh SETBIT).
        // Quy ước của Redis: bit offset 0 là bit CAO NHẤT của byte đầu tiên.
        for (String day : days) {
            byte[] bits = new byte[10_000 / 8];
            for (int user = 0; user < 10_000; user++) {
                if (rnd.nextDouble() < 0.6) bits[user >> 3] |= (byte) (0x80 >>> (user & 7));
            }
            redis.execute((RedisCallback<Boolean>) c -> c.stringCommands().set(day.getBytes(StandardCharsets.UTF_8), bits));
        }
        redis.opsForValue().setBit(days.get(0), 42, true);
        t.step("SETBIT lab:bitmap:checkin:d1 42 1", "OK");
        t.step("GETBIT lab:bitmap:checkin:d1 42", redis.opsForValue().getBit(days.get(0), 42));
        for (String day : days) {
            t.step("BITCOUNT " + day, bitCount(day));
        }
        t.step("BITOP AND lab:bitmap:all3 d1 d2 d3 → BITCOUNT (điểm danh đủ 3 ngày)",
                bitOp(BitOperation.AND, "lab:bitmap:all3", days) == null ? null : bitCount("lab:bitmap:all3"));
        t.step("BITOP OR lab:bitmap:any d1 d2 d3 → BITCOUNT (ít nhất 1 ngày)",
                bitOp(BitOperation.OR, "lab:bitmap:any", days) == null ? null : bitCount("lab:bitmap:any"));
        t.step("STRLEN lab:bitmap:checkin:d1 (bytes cho 10.000 user)", redis.opsForValue().size(days.get(0)));
        return t;
    }

    private Long bitCount(String key) {
        return redis.execute((RedisCallback<Long>) c -> c.stringCommands().bitCount(key.getBytes(StandardCharsets.UTF_8)));
    }

    private Long bitOp(BitOperation op, String dest, List<String> keys) {
        byte[][] raw = keys.stream().map(k -> k.getBytes(StandardCharsets.UTF_8)).toArray(byte[][]::new);
        return redis.execute((RedisCallback<Long>) c ->
                c.stringCommands().bitOp(op, dest.getBytes(StandardCharsets.UTF_8), raw));
    }
}
