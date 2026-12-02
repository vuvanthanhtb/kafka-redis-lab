package com.lab.kafkaredis.kafka;

import java.math.BigDecimal;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import io.swagger.v3.oas.annotations.tags.Tag;

/** REST để kích hoạt từng case Kafka. Kết quả phía consumer xem ở /api/logs?channel=kafka.kXX */
@RestController
@RequestMapping("/api/kafka")
@Tag(name = "Kafka", description = "K01…K18 — các tình huống Kafka")
public class KafkaLabController {

    private final K01BasicCase k01;
    private final K02KeyOrderingCase k02;
    private final K03SendModesCase k03;
    private final K04HeadersCase k04;
    private final K05ConsumerGroupsCase k05;
    private final K06BatchCase k06;
    private final K07ManualAckCase k07;
    private final K08RetryDltCase k08;
    private final K09RetryTopicCase k09;
    private final K10TransactionCase k10;
    private final K11RequestReplyCase k11;
    private final K12FilterCase k12;
    private final K13MultiTypeCase k13;
    private final K14ReplayCase k14;
    private final K15StreamsCase k15;
    private final K16AdminCase k16;
    private final K17CompactionCase k17;
    private final KafkaListenerEndpointRegistry registry;

    public KafkaLabController(K01BasicCase k01, K02KeyOrderingCase k02, K03SendModesCase k03, K04HeadersCase k04,
                              K05ConsumerGroupsCase k05, K06BatchCase k06, K07ManualAckCase k07,
                              K08RetryDltCase k08, K09RetryTopicCase k09, K10TransactionCase k10,
                              K11RequestReplyCase k11, K12FilterCase k12, K13MultiTypeCase k13,
                              K14ReplayCase k14, K15StreamsCase k15, K16AdminCase k16,
                              K17CompactionCase k17, KafkaListenerEndpointRegistry registry) {
        this.k01 = k01;
        this.k02 = k02;
        this.k03 = k03;
        this.k04 = k04;
        this.k05 = k05;
        this.k06 = k06;
        this.k07 = k07;
        this.k08 = k08;
        this.k09 = k09;
        this.k10 = k10;
        this.k11 = k11;
        this.k12 = k12;
        this.k13 = k13;
        this.k14 = k14;
        this.k15 = k15;
        this.k16 = k16;
        this.k17 = k17;
        this.registry = registry;
    }

    @PostMapping("/k01/basic")
    public Map<String, Object> basic(@RequestParam(defaultValue = "xin chào Kafka") String message) throws Exception {
        return k01.send(message);
    }

    @PostMapping("/k02/orders")
    public Map<String, Object> orders(@RequestParam(defaultValue = "4") int customers,
                                      @RequestParam(defaultValue = "5") int perCustomer) {
        return k02.sendOrders(customers, perCustomer);
    }

    @GetMapping("/k02/stats")
    public Map<String, Object> orderStats() {
        return k02.stats();
    }

    @PostMapping("/k03/send")
    public Map<String, Object> sendModes(@RequestParam(defaultValue = "sync") String mode,
                                         @RequestParam(defaultValue = "hello") String message,
                                         @RequestParam(required = false) Integer partition) throws Exception {
        return k03.send(mode, message, partition);
    }

    @PostMapping("/k04/headers")
    public Map<String, Object> headers(@RequestParam(defaultValue = "có header") String message,
                                       @RequestParam(defaultValue = "acme") String tenant) throws Exception {
        return k04.send(message, tenant);
    }

    @PostMapping("/k05/broadcast")
    public Map<String, Object> broadcast(@RequestParam(defaultValue = "9") int count) {
        return k05.send(count);
    }

    @PostMapping("/k06/batch")
    public Map<String, Object> batch(@RequestParam(defaultValue = "200") int count) {
        return k06.send(count);
    }

    @PostMapping("/k07/manual-ack")
    public Map<String, Object> manualAck(@RequestParam(defaultValue = "hãy nack tôi") String message) throws Exception {
        return k07.send(message);
    }

    @PostMapping("/k08/retry")
    public Map<String, Object> retry(@RequestParam(defaultValue = "fail-1") String message) throws Exception {
        return k08.send(message);
    }

    @PostMapping("/k08/poison-pill")
    public Map<String, Object> poisonPill() throws Exception {
        return k08.sendPoisonPill();
    }

    @PostMapping("/k09/payments")
    public Map<String, Object> payments(@RequestParam(defaultValue = "150000") BigDecimal amount,
                                        @RequestParam(defaultValue = "2") int failTimes) throws Exception {
        return k09.pay(amount, failTimes);
    }

    @PostMapping("/k10/tx")
    public Map<String, Object> tx(@RequestParam(defaultValue = "false") boolean fail) {
        return k10.sendInTransaction(fail);
    }

    @PostMapping("/k10/eos")
    public Map<String, Object> eos(@RequestParam(defaultValue = "exactly once") String text) throws Exception {
        return k10.sendForEos(text);
    }

    @GetMapping("/k11/quote")
    public Map<String, Object> quote(@RequestParam(defaultValue = "VNM") String symbol,
                                     @RequestParam(defaultValue = "100") int quantity) throws Exception {
        return k11.quote(symbol, quantity);
    }

    @PostMapping("/k12/filter")
    public Map<String, Object> filter() {
        return k12.send();
    }

    @PostMapping("/k13/notifications")
    public Map<String, Object> notifications() {
        return k13.send();
    }

    @PostMapping("/k14/send")
    public Map<String, Object> replaySend(@RequestParam(defaultValue = "5") int count) {
        return k14.send(count);
    }

    /** from = beginning | end | timestamp (value = epoch ms) | offset (value = offset) */
    @PostMapping("/k14/replay")
    public Map<String, Object> replay(@RequestParam(defaultValue = "beginning") String from,
                                      @RequestParam(required = false) Long value) {
        return k14.replay(from, value);
    }

    @PostMapping("/k15/text")
    public Map<String, Object> streamsText(
            @RequestParam(defaultValue = "Kafka Streams đếm từ, Kafka đếm từng từ một") String text) throws Exception {
        return k15.send(text);
    }

    @GetMapping("/k15/counts")
    public Map<String, Object> streamsCounts(@RequestParam(defaultValue = "10") int top) {
        return k15.counts(top);
    }

    @GetMapping("/k16/topics")
    public List<Map<String, Object>> topics() throws Exception {
        return k16.topics();
    }

    @PostMapping("/k16/topics")
    public Map<String, Object> createTopic(@RequestParam String name,
                                           @RequestParam(defaultValue = "3") int partitions) {
        return k16.createTopic(name, partitions);
    }

    @GetMapping("/k16/groups")
    public List<Map<String, Object>> groups() throws Exception {
        return k16.groups();
    }

    @GetMapping("/k16/groups/{groupId}/lag")
    public Map<String, Object> lag(@PathVariable String groupId) throws Exception {
        return k16.lag(groupId);
    }

    @PutMapping("/k17/compacted/{key}")
    public Map<String, Object> compactPut(@PathVariable String key, @RequestParam String value) throws Exception {
        return k17.put(key, value);
    }

    @DeleteMapping("/k17/compacted/{key}")
    public Map<String, Object> compactDelete(@PathVariable String key) throws Exception {
        return k17.delete(key);
    }

    @GetMapping("/k17/compacted")
    public Map<String, Object> compactView() {
        return k17.view();
    }

    @GetMapping("/k17/compacted/raw")
    public List<Map<String, Object>> compactRaw() {
        return k17.raw();
    }

    // ───────────── vòng đời listener container (dùng cho mọi case, vd. K18) ─────────────

    @GetMapping("/containers")
    public List<Map<String, Object>> containers() {
        return registry.getAllListenerContainers().stream()
                .sorted(Comparator.comparing(MessageListenerContainer::getListenerId))
                .map(KafkaLabController::describe)
                .toList();
    }

    /** action = pause | resume | stop | start */
    @PostMapping("/containers/{id}/{action}")
    public Map<String, Object> container(@PathVariable String id, @PathVariable String action) {
        MessageListenerContainer c = registry.getListenerContainer(id);
        if (c == null) throw new IllegalArgumentException("không có container " + id);
        switch (action) {
            case "pause" -> c.pause();
            case "resume" -> c.resume();
            case "stop" -> c.stop();
            case "start" -> c.start();
            default -> throw new IllegalArgumentException("action = pause | resume | stop | start");
        }
        return describe(c);
    }

    private static Map<String, Object> describe(MessageListenerContainer c) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("id", c.getListenerId());
        m.put("group", c.getGroupId());
        m.put("running", c.isRunning());
        m.put("pauseRequested", c.isPauseRequested());
        m.put("paused", c.isContainerPaused());
        var assigned = c.getAssignedPartitions();
        m.put("assigned", assigned == null ? List.of() : assigned.stream().map(Object::toString).sorted().toList());
        return m;
    }
}
