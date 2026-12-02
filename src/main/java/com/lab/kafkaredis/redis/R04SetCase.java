package com.lab.kafkaredis.redis;

import java.util.List;
import java.util.TreeSet;

import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import com.lab.kafkaredis.common.Trace;

/** R04 – Set: phần tử duy nhất, kiểm tra thành viên, giao/hợp/hiệu (tag, bạn chung...). */
@Component
public class R04SetCase {

    private final StringRedisTemplate redis;

    public R04SetCase(StringRedisTemplate redis) {
        this.redis = redis;
    }

    public Trace demo() {
        var t = new Trace("R04 – Set");
        var ops = redis.opsForSet();
        redis.delete(List.of("lab:set:friends:an", "lab:set:friends:binh"));

        t.step("SADD lab:set:friends:an chi dung giang hoa chi", ops.add("lab:set:friends:an", "chi", "dung", "giang", "hoa", "chi"));
        t.step("SADD lab:set:friends:binh dung hoa khanh", ops.add("lab:set:friends:binh", "dung", "hoa", "khanh"));
        t.step("SCARD lab:set:friends:an (phần tử trùng bị bỏ)", ops.size("lab:set:friends:an"));
        t.step("SISMEMBER lab:set:friends:an hoa", ops.isMember("lab:set:friends:an", "hoa"));
        t.step("SMISMEMBER lab:set:friends:an hoa khanh", ops.isMember("lab:set:friends:an", "hoa", "khanh"));
        t.step("SINTER an binh (bạn chung)", new TreeSet<>(ops.intersect("lab:set:friends:an", "lab:set:friends:binh")));
        t.step("SUNION an binh", new TreeSet<>(ops.union("lab:set:friends:an", "lab:set:friends:binh")));
        t.step("SDIFF binh an (gợi ý kết bạn cho An)", ops.difference("lab:set:friends:binh", "lab:set:friends:an"));
        t.step("SRANDMEMBER lab:set:friends:an 2", ops.distinctRandomMembers("lab:set:friends:an", 2));
        t.step("SPOP lab:set:friends:an (bốc thăm & xoá)", ops.pop("lab:set:friends:an"));
        return t;
    }
}
