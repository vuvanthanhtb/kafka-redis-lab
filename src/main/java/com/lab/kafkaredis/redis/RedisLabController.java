package com.lab.kafkaredis.redis;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import java.util.Map;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import com.lab.kafkaredis.common.Trace;
import com.lab.kafkaredis.redis.session.UserSession;

import io.swagger.v3.oas.annotations.tags.Tag;

/** REST để chạy từng case Redis. Các "demo" trả về Trace: lệnh Redis tương đương + kết quả từng bước. */
@RestController
@RequestMapping("/api/redis")
@Tag(name = "Redis", description = "R01…R20 — các tình huống Redis")
public class RedisLabController {

    private final R01StringsCase r01;
    private final R02HashCase r02;
    private final R03ListCase r03;
    private final R04SetCase r04;
    private final R05LeaderboardCase r05;
    private final R06HyperLogLogCase r06;
    private final R07BitmapCase r07;
    private final R08GeoCase r08;
    private final R09CacheCase r09;
    private final R10CacheAsideCase r10;
    private final R11DistributedLockCase r11;
    private final R12RateLimitCase r12;
    private final R13PubSubCase r13;
    private final R14StreamsCase r14;
    private final R15TransactionCase r15;
    private final R16PipelineCase r16;
    private final R17LuaFlashSaleCase r17;
    private final R18KeyspaceEventsCase r18;
    private final R19RepositoryCase r19;
    private final R20KeysCase r20;

    public RedisLabController(R01StringsCase r01, R02HashCase r02, R03ListCase r03, R04SetCase r04,
                              R05LeaderboardCase r05, R06HyperLogLogCase r06, R07BitmapCase r07, R08GeoCase r08,
                              R09CacheCase r09, R10CacheAsideCase r10, R11DistributedLockCase r11,
                              R12RateLimitCase r12, R13PubSubCase r13, R14StreamsCase r14,
                              R15TransactionCase r15, R16PipelineCase r16, R17LuaFlashSaleCase r17,
                              R18KeyspaceEventsCase r18, R19RepositoryCase r19, R20KeysCase r20) {
        this.r01 = r01;
        this.r02 = r02;
        this.r03 = r03;
        this.r04 = r04;
        this.r05 = r05;
        this.r06 = r06;
        this.r07 = r07;
        this.r08 = r08;
        this.r09 = r09;
        this.r10 = r10;
        this.r11 = r11;
        this.r12 = r12;
        this.r13 = r13;
        this.r14 = r14;
        this.r15 = r15;
        this.r16 = r16;
        this.r17 = r17;
        this.r18 = r18;
        this.r19 = r19;
        this.r20 = r20;
    }

    // ───────────── kiểu dữ liệu ─────────────

    @PostMapping("/r01/strings")
    public Trace strings() {
        return r01.demo();
    }

    @PostMapping("/r02/hash")
    public Trace hash() {
        return r02.demo();
    }

    @PostMapping("/r03/list")
    public Trace list() {
        return r03.demo();
    }

    @PostMapping("/r04/set")
    public Trace set() {
        return r04.demo();
    }

    @PostMapping("/r05/demo")
    public Trace zsetDemo() {
        return r05.demo();
    }

    @PostMapping("/r05/leaderboard/{player}")
    public Map<String, Object> addPoints(@PathVariable String player, @RequestParam(defaultValue = "10") double points) {
        return r05.addPoints(player, points);
    }

    @GetMapping("/r05/leaderboard")
    public List<Map<String, Object>> top(@RequestParam(defaultValue = "10") int top) {
        return r05.top(top);
    }

    @GetMapping("/r05/leaderboard/{player}")
    public Map<String, Object> player(@PathVariable String player) {
        return r05.player(player);
    }

    @PostMapping("/r06/hyperloglog")
    public Trace hyperLogLog(@RequestParam(defaultValue = "20000") int unique) {
        return r06.demo(unique);
    }

    @PostMapping("/r07/bitmap")
    public Trace bitmap() {
        return r07.demo();
    }

    @PostMapping("/r08/geo")
    public Trace geo() {
        return r08.demo();
    }

    @GetMapping("/r08/geo/nearby")
    public List<Map<String, Object>> nearby(@RequestParam(defaultValue = "105.8522") double lon,
                                            @RequestParam(defaultValue = "21.0287") double lat,
                                            @RequestParam(defaultValue = "3") double km,
                                            @RequestParam(defaultValue = "10") int limit) {
        return r08.nearby(lon, lat, km, limit);
    }

    // ───────────── cache ─────────────

    @GetMapping("/r09/products/{id}")
    public Map<String, Object> product(@PathVariable long id) {
        return r09.find(id);
    }

    @GetMapping("/r09/products")
    public Map<String, Object> search(@RequestParam(defaultValue = "bún") String keyword) {
        return r09.search(keyword);
    }

    @PutMapping("/r09/products/{id}/price")
    public Map<String, Object> updatePrice(@PathVariable long id, @RequestParam BigDecimal price) {
        return r09.updatePrice(id, price);
    }

    @DeleteMapping("/r09/products/cache")
    public Map<String, Object> evict(@RequestParam(required = false) Long id) {
        return r09.evict(id);
    }

    @GetMapping("/r10/cache-aside/{id}")
    public Map<String, Object> cacheAside(@PathVariable long id) throws InterruptedException {
        return r10.get(id);
    }

    // ───────────── đồng thời ─────────────

    @PostMapping("/r11/lock/counter")
    public Map<String, Object> lockCounter(@RequestParam(defaultValue = "50") int workers,
                                           @RequestParam(defaultValue = "true") boolean useLock) throws Exception {
        return r11.counterDemo(workers, useLock);
    }

    @PostMapping("/r11/lock/safety")
    public Trace lockSafety() throws InterruptedException {
        return r11.safetyDemo();
    }

    @PostMapping("/r11/lock/{name}")
    public Map<String, Object> lock(@PathVariable String name, @RequestParam(defaultValue = "30") long ttlSeconds)
            throws InterruptedException {
        var token = r11.tryLock(name, Duration.ofSeconds(ttlSeconds), Duration.ZERO);
        return Map.of("acquired", token.isPresent(), "token", token.orElse("-"));
    }

    @DeleteMapping("/r11/lock/{name}")
    public Map<String, Object> unlock(@PathVariable String name, @RequestParam String token) {
        return Map.of("released", r11.unlock(name, token));
    }

    /** algo = fixed | sliding | bucket. Trả 429 khi vượt giới hạn. */
    @GetMapping("/r12/rate-limit/{algo}/{user}")
    public ResponseEntity<R12RateLimitCase.Decision> rateLimit(@PathVariable String algo, @PathVariable String user,
                                                               @RequestParam(defaultValue = "5") int limit,
                                                               @RequestParam(defaultValue = "10") int windowSeconds) {
        var d = r12.check(algo, user, limit, windowSeconds);
        return ResponseEntity.status(d.allowed() ? HttpStatus.OK : HttpStatus.TOO_MANY_REQUESTS)
                .header("X-RateLimit-Remaining", String.valueOf(d.remaining()))
                .body(d);
    }

    @PostMapping("/r12/rate-limit/{algo}/burst")
    public Map<String, Object> burst(@PathVariable String algo,
                                     @RequestParam(defaultValue = "12") int requests,
                                     @RequestParam(defaultValue = "5") int limit,
                                     @RequestParam(defaultValue = "10") int windowSeconds,
                                     @RequestParam(defaultValue = "0") long gapMs) throws InterruptedException {
        return r12.burst(algo, requests, limit, windowSeconds, gapMs);
    }

    // ───────────── messaging ─────────────

    @PostMapping("/r13/publish")
    public Map<String, Object> publish(@RequestParam(defaultValue = "lab:chat") String channel,
                                       @RequestParam(defaultValue = "xin chào") String message) {
        return r13.publish(channel, message);
    }

    @PostMapping("/r14/stream")
    public Map<String, Object> streamAdd(@RequestParam(defaultValue = "order-1") String orderId,
                                         @RequestParam(defaultValue = "ok") String note) {
        return r14.add(orderId, note);
    }

    @GetMapping("/r14/stream")
    public Map<String, Object> streamInfo() {
        return r14.info();
    }

    @PostMapping("/r14/stream/claim")
    public Map<String, Object> streamClaim(@RequestParam(defaultValue = "1000") long minIdleMs) {
        return r14.claim(minIdleMs);
    }

    // ───────────── nguyên tử & hiệu năng ─────────────

    @PostMapping("/r15/transaction")
    public Trace transaction(@RequestParam(defaultValue = "true") boolean conflict) {
        return r15.demo(conflict);
    }

    @PostMapping("/r16/pipeline")
    public Map<String, Object> pipeline(@RequestParam(defaultValue = "5000") int ops) {
        return r16.compare(ops);
    }

    @PostMapping("/r17/flash-sale")
    public Map<String, Object> flashSale(@RequestParam(defaultValue = "10") int stock,
                                         @RequestParam(defaultValue = "100") int requests,
                                         @RequestParam(defaultValue = "true") boolean atomic) throws Exception {
        return r17.run(stock, requests, atomic);
    }

    @PostMapping("/r18/expire")
    public Map<String, Object> expire(@RequestParam(defaultValue = "lab:ks:otp:0900000000") String key,
                                      @RequestParam(defaultValue = "3") long seconds) {
        return r18.setWithTtl(key, seconds);
    }

    // ───────────── repository ─────────────

    @PostMapping("/r19/sessions")
    public UserSession createSession(@RequestParam(defaultValue = "u1") String userId,
                                     @RequestParam(defaultValue = "iphone") String device,
                                     @RequestParam(defaultValue = "600") long ttlSeconds) {
        return r19.create(userId, device, ttlSeconds);
    }

    @GetMapping("/r19/sessions")
    public List<UserSession> sessions(@RequestParam(defaultValue = "u1") String userId) {
        return r19.byUser(userId);
    }

    @GetMapping("/r19/sessions/{id}")
    public UserSession session(@PathVariable String id) {
        return r19.get(id);
    }

    @GetMapping("/r19/sessions/{id}/raw")
    public Map<String, Object> sessionRaw(@PathVariable String id) {
        return r19.raw(id);
    }

    @DeleteMapping("/r19/sessions/{id}")
    public void deleteSession(@PathVariable String id) {
        r19.delete(id);
    }

    // ───────────── quản lý key ─────────────

    @GetMapping("/r20/keys")
    public List<Map<String, Object>> keys(@RequestParam(defaultValue = "lab:*") String pattern,
                                          @RequestParam(defaultValue = "200") int limit) {
        return r20.scan(pattern, limit);
    }

    @DeleteMapping("/r20/keys")
    public Map<String, Object> deleteKeys(@RequestParam(defaultValue = "lab:*") String pattern) {
        return r20.delete(pattern);
    }
}
