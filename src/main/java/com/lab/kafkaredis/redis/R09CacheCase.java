package com.lab.kafkaredis.redis;

import java.math.BigDecimal;
import java.util.LinkedHashMap;
import java.util.Map;

import org.springframework.stereotype.Component;

import com.lab.kafkaredis.redis.product.ProductRepository;
import com.lab.kafkaredis.redis.product.ProductService;

/** R09 – Spring Cache (@Cacheable/@CachePut/@CacheEvict) trên Redis; đo thời gian để thấy HIT/MISS. */
@Component
public class R09CacheCase {

    private final ProductService service;
    private final ProductRepository repository;

    public R09CacheCase(ProductService service, ProductRepository repository) {
        this.service = service;
        this.repository = repository;
    }

    public Map<String, Object> find(long id) {
        return timed(() -> service.find(id));
    }

    public Map<String, Object> search(String keyword) {
        return timed(() -> service.search(keyword));
    }

    public Map<String, Object> updatePrice(long id, BigDecimal price) {
        return timed(() -> service.updatePrice(id, price));
    }

    public Map<String, Object> evict(Long id) {
        if (id == null) service.evictAll();
        else service.evict(id);
        return Map.of("evicted", id == null ? "ALL" : id);
    }

    private Map<String, Object> timed(java.util.function.Supplier<Object> call) {
        long before = repository.queryCount();
        long start = System.nanoTime();
        Object result = call.get();
        long ms = (System.nanoTime() - start) / 1_000_000;
        boolean hitDb = repository.queryCount() > before;
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("source", hitDb ? "DATABASE (cache miss)" : "REDIS (cache hit)");
        out.put("elapsedMs", ms);
        out.put("result", result);
        out.put("totalDbQueries", repository.queryCount());
        return out;
    }
}
