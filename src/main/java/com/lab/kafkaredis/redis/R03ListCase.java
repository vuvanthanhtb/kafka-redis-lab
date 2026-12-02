package com.lab.kafkaredis.redis;

import java.time.Duration;
import java.util.List;

import org.springframework.data.redis.connection.RedisListCommands.Direction;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import com.lab.kafkaredis.common.Trace;

/** R03 – List: hàng đợi FIFO, ngăn xếp, danh sách "mới nhất" có giới hạn, hàng đợi tin cậy (LMOVE), BLPOP. */
@Component
public class R03ListCase {

    private final StringRedisTemplate redis;

    public R03ListCase(StringRedisTemplate redis) {
        this.redis = redis;
    }

    public Trace demo() {
        var t = new Trace("R03 – List");
        var ops = redis.opsForList();
        redis.delete(List.of("lab:list:jobs", "lab:list:stack", "lab:list:recent", "lab:list:processing", "lab:list:empty"));

        t.note("Queue (FIFO): RPUSH vào cuối, LPOP ở đầu");
        t.step("RPUSH lab:list:jobs j1 j2 j3", ops.rightPushAll("lab:list:jobs", "j1", "j2", "j3"));
        t.step("LPOP lab:list:jobs", ops.leftPop("lab:list:jobs"));

        t.note("Stack (LIFO): LPUSH + LPOP");
        ops.leftPushAll("lab:list:stack", "a", "b", "c");
        t.step("LPUSH lab:list:stack a b c → LPOP", ops.leftPop("lab:list:stack"));

        t.note("Danh sách 5 mục mới nhất: LPUSH + LTRIM");
        for (int i = 1; i <= 8; i++) {
            ops.leftPush("lab:list:recent", "xem-sp-" + i);
            ops.trim("lab:list:recent", 0, 4);
        }
        t.step("LRANGE lab:list:recent 0 -1", ops.range("lab:list:recent", 0, -1));

        t.note("Hàng đợi tin cậy: LMOVE jobs → processing; xử lý xong mới LREM");
        String job = ops.move("lab:list:jobs", Direction.LEFT, "lab:list:processing", Direction.RIGHT);
        t.step("LMOVE lab:list:jobs lab:list:processing LEFT RIGHT", job);
        t.step("LRANGE lab:list:processing 0 -1", ops.range("lab:list:processing", 0, -1));
        t.step("LREM lab:list:processing 1 " + job + " (đã xử lý xong)", ops.remove("lab:list:processing", 1, job));
        t.step("LLEN lab:list:jobs", ops.size("lab:list:jobs"));

        t.note("BLPOP: chặn chờ phần tử (ở đây hết hạn sau 1s vì list rỗng)");
        long start = System.currentTimeMillis();
        String popped = ops.leftPop("lab:list:empty", Duration.ofSeconds(1));
        t.step("BLPOP lab:list:empty 1 → sau " + (System.currentTimeMillis() - start) + "ms", popped);
        return t;
    }
}
