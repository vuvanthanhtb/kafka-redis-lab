package com.lab.kafkaredis.redis;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ZSetOperations.TypedTuple;
import org.springframework.stereotype.Component;

import com.lab.kafkaredis.common.Trace;

/** R05 – Sorted Set: bảng xếp hạng thời gian thực (ZINCRBY, ZREVRANGE, ZREVRANK, ZCOUNT...). */
@Component
public class R05LeaderboardCase {

    static final String KEY = "lab:zset:leaderboard";

    private final StringRedisTemplate redis;

    public R05LeaderboardCase(StringRedisTemplate redis) {
        this.redis = redis;
    }

    public Map<String, Object> addPoints(String player, double points) {
        Double score = redis.opsForZSet().incrementScore(KEY, player, points);
        return Map.of("player", player, "score", score, "rank", rank(player));
    }

    public List<Map<String, Object>> top(int n) {
        List<Map<String, Object>> out = new ArrayList<>();
        var tuples = redis.opsForZSet().reverseRangeWithScores(KEY, 0, n - 1);
        int rank = 1;
        if (tuples != null) {
            for (TypedTuple<String> tp : tuples) {
                out.add(Map.of("rank", rank++, "player", tp.getValue(), "score", tp.getScore()));
            }
        }
        return out;
    }

    public Map<String, Object> player(String player) {
        Long r = redis.opsForZSet().reverseRank(KEY, player);
        if (r == null) throw new IllegalArgumentException("không có người chơi " + player);
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("player", player);
        out.put("rank", r + 1);
        out.put("score", redis.opsForZSet().score(KEY, player));
        out.put("around", redis.opsForZSet().reverseRange(KEY, Math.max(0, r - 1), r + 1));
        return out;
    }

    private Long rank(String player) {
        Long r = redis.opsForZSet().reverseRank(KEY, player);
        return r == null ? null : r + 1;
    }

    public Trace demo() {
        var t = new Trace("R05 – Sorted Set");
        var ops = redis.opsForZSet();
        String key = "lab:zset:demo";
        redis.delete(key);
        var rnd = new Random(42);
        for (String p : List.of("an", "binh", "chi", "dung", "giang", "hoa", "khanh", "linh")) {
            ops.add(key, p, rnd.nextInt(100));
        }
        t.step("ZADD lab:zset:demo <8 người chơi điểm ngẫu nhiên>", ops.zCard(key));
        t.step("ZINCRBY lab:zset:demo 25 an", ops.incrementScore(key, "an", 25));
        t.step("ZREVRANGE lab:zset:demo 0 2 WITHSCORES (top 3)", tuples(ops.reverseRangeWithScores(key, 0, 2)));
        t.step("ZREVRANK lab:zset:demo an (0 = hạng nhất)", ops.reverseRank(key, "an"));
        t.step("ZSCORE lab:zset:demo binh", ops.score(key, "binh"));
        t.step("ZCOUNT lab:zset:demo 50 100", ops.count(key, 50, 100));
        t.step("ZRANGEBYSCORE lab:zset:demo 0 40", ops.rangeByScore(key, 0, 40));
        t.step("ZREMRANGEBYRANK lab:zset:demo 0 2 (bỏ 3 người thấp nhất)", ops.removeRange(key, 0, 2));
        t.step("ZRANGE lab:zset:demo 0 -1 WITHSCORES", tuples(ops.rangeWithScores(key, 0, -1)));
        t.step("ZPOPMAX lab:zset:demo", tuples(ops.popMax(key, 1)));
        return t;
    }

    private static List<String> tuples(java.util.Set<TypedTuple<String>> set) {
        return set == null ? List.of() : set.stream().map(tp -> tp.getValue() + "=" + tp.getScore()).toList();
    }
}
