package com.lab.kafkaredis.redis.product;

import java.math.BigDecimal;
import java.util.List;

import org.springframework.cache.annotation.CacheEvict;
import org.springframework.cache.annotation.CachePut;
import org.springframework.cache.annotation.Cacheable;
import org.springframework.cache.annotation.Caching;
import org.springframework.stereotype.Service;

/**
 * R09 – Spring Cache trên Redis.
 * <ul>
 *   <li>@Cacheable: lần đầu đọc DB rồi lưu cache; các lần sau lấy từ Redis.</li>
 *   <li>@CachePut: luôn chạy method rồi GHI ĐÈ cache bằng kết quả mới (write-through).</li>
 *   <li>@CacheEvict: xoá một entry hoặc toàn bộ cache.</li>
 *   <li>sync = true: nhiều request cùng miss chỉ một request được nạp (chống cache stampede trong 1 JVM).</li>
 * </ul>
 */
@Service
public class ProductService {

    private final ProductRepository repository;

    public ProductService(ProductRepository repository) {
        this.repository = repository;
    }

    @Cacheable(cacheNames = "products", key = "#id", unless = "#result == null")
    public Product find(long id) {
        return repository.findById(id);
    }

    @Cacheable(cacheNames = "product-search", key = "#keyword.toLowerCase()", sync = true)
    public List<Product> search(String keyword) {
        return repository.search(keyword);
    }

    @Caching(put = @CachePut(cacheNames = "products", key = "#id"),
            evict = @CacheEvict(cacheNames = "product-search", allEntries = true))
    public Product updatePrice(long id, BigDecimal price) {
        return repository.updatePrice(id, price);
    }

    @CacheEvict(cacheNames = "products", key = "#id")
    public void evict(long id) {
    }

    @CacheEvict(cacheNames = {"products", "product-search"}, allEntries = true)
    public void evictAll() {
    }
}
