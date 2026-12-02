package com.lab.kafkaredis.redis;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import com.lab.kafkaredis.common.Trace;
import com.lab.kafkaredis.redis.product.Product;

/** R01 – String: SET/GET/TTL, NX/XX, bộ đếm INCR, MSET/MGET, GETDEL/GETEX, lưu object dạng JSON. */
@Component
public class R01StringsCase {

    private final StringRedisTemplate redis;
    private final RedisTemplate<String, Object> json;

    public R01StringsCase(StringRedisTemplate redis, RedisTemplate<String, Object> json) {
        this.redis = redis;
        this.json = json;
    }

    public Trace demo() {
        var t = new Trace("R01 – String");
        var ops = redis.opsForValue();
        redis.delete(List.of("lab:str:greeting", "lab:str:lock", "lab:str:counter", "lab:str:a", "lab:str:b"));

        ops.set("lab:str:greeting", "xin chào", Duration.ofSeconds(60));
        t.step("SET lab:str:greeting 'xin chào' EX 60", "OK");
        t.step("GET lab:str:greeting", ops.get("lab:str:greeting"));
        t.step("TTL lab:str:greeting", redis.getExpire("lab:str:greeting"));
        t.step("APPEND lab:str:greeting ' Redis'", ops.append("lab:str:greeting", " Redis"));
        t.step("STRLEN lab:str:greeting", ops.size("lab:str:greeting"));

        t.note("SET NX = chỉ ghi khi CHƯA có (nền tảng của khoá phân tán, chống trùng)");
        t.step("SET lab:str:lock A NX EX 30", ops.setIfAbsent("lab:str:lock", "A", Duration.ofSeconds(30)));
        t.step("SET lab:str:lock B NX EX 30", ops.setIfAbsent("lab:str:lock", "B", Duration.ofSeconds(30)));
        t.step("SET lab:str:missing X XX (chỉ ghi khi ĐÃ có)", ops.setIfPresent("lab:str:missing", "X"));

        t.note("Bộ đếm nguyên tử");
        t.step("INCR lab:str:counter", ops.increment("lab:str:counter"));
        t.step("INCRBY lab:str:counter 10", ops.increment("lab:str:counter", 10));
        t.step("DECR lab:str:counter", ops.decrement("lab:str:counter"));
        t.step("INCRBYFLOAT lab:str:counter 0.5", ops.increment("lab:str:counter", 0.5));

        ops.multiSet(Map.of("lab:str:a", "1", "lab:str:b", "2"));
        t.step("MSET lab:str:a 1 lab:str:b 2", "OK");
        t.step("MGET lab:str:a lab:str:b lab:str:none", ops.multiGet(List.of("lab:str:a", "lab:str:b", "lab:str:none")));
        t.step("GETEX lab:str:a EX 10 (đọc + đặt TTL)", ops.getAndExpire("lab:str:a", Duration.ofSeconds(10)));
        t.step("GETDEL lab:str:b (đọc rồi xoá)", ops.getAndDelete("lab:str:b"));
        t.step("EXISTS lab:str:b", redis.hasKey("lab:str:b"));

        t.note("Lưu object Java dạng JSON (GenericJacksonJsonRedisSerializer)");
        var product = new Product(99, "Bánh xèo", new java.math.BigDecimal("45000"), java.time.Instant.now());
        json.opsForValue().set("lab:str:product:99", product, Duration.ofMinutes(5));
        t.step("SET lab:str:product:99 <Product>", "OK");
        t.step("GET (chuỗi thô trong Redis)", ops.get("lab:str:product:99"));
        Object back = json.opsForValue().get("lab:str:product:99");
        t.step("GET (đọc lại thành " + (back == null ? "null" : back.getClass().getSimpleName()) + ")", back);
        return t;
    }
}
