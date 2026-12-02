package com.lab.kafkaredis.redis.product;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

import org.springframework.stereotype.Repository;

/** "Database" giả lập: mỗi truy vấn chậm 500ms để thấy rõ tác dụng của cache. */
@Repository
public class ProductRepository {

    private static final long LATENCY_MS = 500;

    private final Map<Long, Product> rows = new ConcurrentHashMap<>();
    private final AtomicLong queries = new AtomicLong();

    public ProductRepository() {
        String[] names = {"Cà phê sữa đá", "Bánh mì thịt", "Phở bò", "Bún chả", "Trà sen", "Bánh cuốn",
                "Cơm tấm", "Chè ba màu", "Gỏi cuốn", "Bún bò Huế"};
        for (int i = 0; i < names.length; i++) {
            long id = i + 1;
            rows.put(id, new Product(id, names[i], BigDecimal.valueOf(20_000L + i * 5_000L), Instant.now()));
        }
    }

    public Product findById(long id) {
        slow();
        return rows.get(id);
    }

    public List<Product> search(String keyword) {
        slow();
        String k = keyword.toLowerCase();
        return rows.values().stream().filter(p -> p.name().toLowerCase().contains(k))
                .sorted((a, b) -> Long.compare(a.id(), b.id())).toList();
    }

    public Product updatePrice(long id, BigDecimal price) {
        slow();
        Product updated = rows.computeIfPresent(id, (k, p) -> new Product(p.id(), p.name(), price, Instant.now()));
        if (updated == null) throw new IllegalArgumentException("không có sản phẩm " + id);
        return updated;
    }

    public long queryCount() {
        return queries.get();
    }

    private void slow() {
        queries.incrementAndGet();
        try {
            Thread.sleep(LATENCY_MS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
