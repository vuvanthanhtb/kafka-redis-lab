package com.lab.kafkaredis.combo;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import io.swagger.v3.oas.annotations.tags.Tag;

@RestController
@RequestMapping("/api/combo")
@Tag(name = "Combo", description = "C01…C03 — kết hợp Kafka + Redis trong tình huống thực tế")
public class ComboController {

    private final C01IdempotentConsumerCase c01;
    private final C02CacheInvalidationCase c02;
    private final C03RealtimeAnalyticsCase c03;

    public ComboController(C01IdempotentConsumerCase c01, C02CacheInvalidationCase c02, C03RealtimeAnalyticsCase c03) {
        this.c01 = c01;
        this.c02 = c02;
        this.c03 = c03;
    }

    @PostMapping("/c01/events")
    public Map<String, Object> idempotent(@RequestParam(defaultValue = "acc-1") String account,
                                          @RequestParam(defaultValue = "100") long amount,
                                          @RequestParam(defaultValue = "3") int times) {
        return c01.send(account, amount, times);
    }

    @GetMapping("/c01/balances")
    public Map<Object, Object> balances() {
        return c01.balances();
    }

    @PutMapping("/c02/products/{id}/price")
    public Map<String, Object> updatePrice(@PathVariable long id, @RequestParam BigDecimal price) throws Exception {
        return c02.updatePrice(id, price);
    }

    @PostMapping("/c03/pageviews")
    public Map<String, Object> pageViews(@RequestParam(defaultValue = "1000") int count,
                                         @RequestParam(defaultValue = "200") int visitors) {
        return c03.simulate(count, visitors);
    }

    @GetMapping("/c03/trending")
    public List<Map<String, Object>> trending(@RequestParam(defaultValue = "5") int top) {
        return c03.trending(top);
    }
}
