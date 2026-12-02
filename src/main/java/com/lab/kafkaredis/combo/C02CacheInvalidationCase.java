package com.lab.kafkaredis.combo;

import static com.lab.kafkaredis.kafka.KafkaTopics.PRODUCT_CHANGED;

import java.math.BigDecimal;
import java.util.Map;

import org.springframework.cache.Cache;
import org.springframework.cache.CacheManager;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import com.lab.kafkaredis.common.LabLog;
import com.lab.kafkaredis.kafka.model.ProductChanged;
import com.lab.kafkaredis.redis.product.ProductRepository;

/**
 * C02 – Huỷ cache theo sự kiện: service ghi DB rồi phát ProductChanged lên Kafka; mọi instance
 * (mỗi instance một group ngẫu nhiên → đều nhận) xoá entry tương ứng trong cache Redis/cục bộ.
 */
@Component
public class C02CacheInvalidationCase {

    private final ProductRepository repository;
    private final KafkaTemplate<String, Object> kafka;
    private final CacheManager cacheManager;
    private final LabLog log;

    public C02CacheInvalidationCase(ProductRepository repository, KafkaTemplate<String, Object> kafka,
                                    CacheManager cacheManager, LabLog log) {
        this.repository = repository;
        this.kafka = kafka;
        this.cacheManager = cacheManager;
        this.log = log;
    }

    public Map<String, Object> updatePrice(long id, BigDecimal price) throws Exception {
        var product = repository.updatePrice(id, price); // chỉ ghi DB, KHÔNG đụng cache
        kafka.send(PRODUCT_CHANGED, String.valueOf(id), new ProductChanged(id, "price=" + price)).get();
        return Map.of("db", product, "next", "GET /api/redis/r09/products/" + id + " sẽ là MISS rồi lấy giá mới");
    }

    @KafkaListener(id = "c02-cache-invalidation", topics = PRODUCT_CHANGED,
            groupId = "lab-cache-invalidation-#{T(java.util.UUID).randomUUID()}",
            properties = "auto.offset.reset=latest")
    public void onChanged(ProductChanged event) {
        Cache cache = cacheManager.getCache("products");
        if (cache != null) cache.evict(event.productId());
        Cache search = cacheManager.getCache("product-search");
        if (search != null) search.clear();
        log.add("combo.c02", "evict products::%d (%s)", event.productId(), event.reason());
    }
}
