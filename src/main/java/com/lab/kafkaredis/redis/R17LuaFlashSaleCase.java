package com.lab.kafkaredis.redis;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.stereotype.Component;

/**
 * R17 – Lua script: gộp "kiểm tra + trừ kho + ghi người mua" thành MỘT thao tác nguyên tử.
 * So sánh với cách làm ngây thơ (GET rồi DECR) bị bán vượt số lượng khi tải đồng thời.
 */
@Component
public class R17LuaFlashSaleCase {

    private static final String STOCK = "lab:sale:stock";
    private static final String BUYERS = "lab:sale:buyers";

    private final StringRedisTemplate redis;
    private final RedisScript<Long> flashSale;

    public R17LuaFlashSaleCase(StringRedisTemplate redis, @Qualifier("flashSaleScript") RedisScript<Long> flashSale) {
        this.redis = redis;
        this.flashSale = flashSale;
    }

    public Map<String, Object> run(int stock, int requests, boolean atomic) throws Exception {
        redis.opsForValue().set(STOCK, String.valueOf(stock));
        redis.delete(BUYERS);
        var sold = new AtomicInteger();
        var soldOut = new AtomicInteger();
        var duplicate = new AtomicInteger();
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> futures = new ArrayList<>();
            for (int i = 0; i < requests; i++) {
                String user = "user-" + (i % (requests * 4 / 5)); // ~20% request là người mua lặp lại
                futures.add(pool.submit(() -> {
                    long r = atomic ? buyAtomic(user) : buyNaive(user);
                    if (r >= 0) sold.incrementAndGet();
                    else if (r == -1) soldOut.incrementAndGet();
                    else duplicate.incrementAndGet();
                    return null;
                }));
            }
            for (Future<?> f : futures) f.get();
        }
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("mode", atomic ? "Lua (nguyên tử)" : "GET rồi DECR (không nguyên tử)");
        out.put("initialStock", stock);
        out.put("requests", requests);
        out.put("sold", sold.get());
        out.put("soldOut", soldOut.get());
        out.put("duplicateBuyer", duplicate.get());
        out.put("finalStock", redis.opsForValue().get(STOCK));
        out.put("oversold", sold.get() > stock);
        return out;
    }

    private long buyAtomic(String user) {
        Long r = redis.execute(flashSale, List.of(STOCK, BUYERS), user, "1");
        return r == null ? -1 : r;
    }

    private long buyNaive(String user) throws InterruptedException {
        if (Boolean.TRUE.equals(redis.opsForSet().isMember(BUYERS, user))) return -2;
        long stock = Long.parseLong(redis.opsForValue().get(STOCK));
        if (stock <= 0) return -1;
        Thread.sleep(2); // khoảng hở giữa "kiểm tra" và "trừ"
        redis.opsForValue().decrement(STOCK);
        redis.opsForSet().add(BUYERS, user);
        return stock - 1;
    }
}
