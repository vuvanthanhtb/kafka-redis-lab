package com.lab.kafkaredis.redis;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;

import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.stereotype.Component;

import com.lab.kafkaredis.redis.product.Product;
import com.lab.kafkaredis.redis.product.ProductRepository;

/**
 * R10 – Cache-aside viết tay (khi cần kiểm soát hơn @Cacheable):
 * <ul>
 *   <li>Negative caching: id không tồn tại vẫn cache marker 30s → chặn "cache penetration".</li>
 *   <li>TTL + jitter ngẫu nhiên → tránh nhiều key hết hạn cùng lúc ("cache avalanche").</li>
 *   <li>Mutex (SET NX) khi miss → chỉ 1 request nạp DB, phần còn lại chờ ("cache breakdown/stampede")
 *       – hoạt động giữa NHIỀU instance, khác với @Cacheable(sync=true) chỉ trong 1 JVM.</li>
 * </ul>
 */
@Component
public class R10CacheAsideCase {

    private static final String NULL_MARKER = "__NULL__";

    private final RedisTemplate<String, Object> redis;
    private final ProductRepository repository;

    public R10CacheAsideCase(RedisTemplate<String, Object> redis, ProductRepository repository) {
        this.redis = redis;
        this.repository = repository;
    }

    public Map<String, Object> get(long id) throws InterruptedException {
        String key = "lab:aside:product:" + id;
        long start = System.nanoTime();
        Map<String, Object> out = new LinkedHashMap<>();
        for (int attempt = 0; attempt < 50; attempt++) {
            Object cached = redis.opsForValue().get(key);
            if (NULL_MARKER.equals(cached)) {
                out.put("source", "NEGATIVE HIT (biết chắc không tồn tại)");
                out.put("product", null);
                break;
            }
            if (cached instanceof Product p) {
                out.put("source", attempt == 0 ? "HIT" : "HIT sau khi chờ request khác nạp");
                out.put("product", p);
                break;
            }
            // miss → giành mutex để nạp DB
            String lock = key + ":loading";
            if (Boolean.TRUE.equals(redis.opsForValue().setIfAbsent(lock, "1", Duration.ofSeconds(5)))) {
                try {
                    Product p = repository.findById(id);
                    if (p == null) {
                        redis.opsForValue().set(key, NULL_MARKER, Duration.ofSeconds(30));
                    } else {
                        long jitter = ThreadLocalRandom.current().nextLong(0, 60);
                        redis.opsForValue().set(key, p, Duration.ofSeconds(300 + jitter));
                    }
                    out.put("source", "MISS → nạp từ DB");
                    out.put("product", p);
                } finally {
                    redis.delete(lock);
                }
                break;
            }
            Thread.sleep(50); // request khác đang nạp
        }
        out.put("ttlSeconds", redis.getExpire(key));
        out.put("elapsedMs", (System.nanoTime() - start) / 1_000_000);
        return out;
    }
}
