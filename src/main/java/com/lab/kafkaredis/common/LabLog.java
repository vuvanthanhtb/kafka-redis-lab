package com.lab.kafkaredis.common;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.atomic.AtomicInteger;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * Nhật ký sự kiện trong bộ nhớ: mọi consumer/listener ghi vào đây để có thể xem kết quả
 * qua {@code GET /api/logs?channel=...} (và để test kiểm tra).
 */
@Component
public class LabLog {

    private static final Logger log = LoggerFactory.getLogger(LabLog.class);
    private static final int MAX = 1000;

    public record Entry(Instant at, String channel, String thread, String message) {}

    private final Deque<Entry> entries = new ConcurrentLinkedDeque<>();
    private final AtomicInteger size = new AtomicInteger();

    public void add(String channel, String format, Object... args) {
        String message = args.length == 0 ? format : format.formatted(args);
        log.info("[{}] {}", channel, message);
        entries.addFirst(new Entry(Instant.now(), channel, Thread.currentThread().getName(), message));
        if (size.incrementAndGet() > MAX && entries.pollLast() != null) {
            size.decrementAndGet();
        }
    }

    /** Các entry mới nhất trước; {@code channelPrefix} rỗng = tất cả. */
    public List<Entry> list(String channelPrefix, int limit) {
        List<Entry> out = new ArrayList<>();
        for (Entry e : entries) {
            if (channelPrefix == null || channelPrefix.isBlank() || e.channel().startsWith(channelPrefix)) {
                out.add(e);
                if (out.size() >= limit) break;
            }
        }
        return out;
    }

    public long count(String channelPrefix, String contains) {
        return entries.stream()
                .filter(e -> e.channel().startsWith(channelPrefix))
                .filter(e -> contains == null || e.message().contains(contains))
                .count();
    }

    public void clear() {
        entries.clear();
        size.set(0);
    }
}
