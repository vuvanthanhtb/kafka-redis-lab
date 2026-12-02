package com.lab.kafkaredis.redis;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;

import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

import com.lab.kafkaredis.redis.session.UserSession;
import com.lab.kafkaredis.redis.session.UserSessionRepository;

/** R19 – Spring Data Redis Repository (@RedisHash, @Indexed, @TimeToLive) và cấu trúc key thực tế. */
@Component
public class R19RepositoryCase {

    private final UserSessionRepository repository;
    private final StringRedisTemplate redis;

    public R19RepositoryCase(UserSessionRepository repository, StringRedisTemplate redis) {
        this.repository = repository;
        this.redis = redis;
    }

    public UserSession create(String userId, String device, long ttlSeconds) {
        return repository.save(new UserSession(UUID.randomUUID().toString(), userId, device, Instant.now(), ttlSeconds));
    }

    public List<UserSession> byUser(String userId) {
        return repository.findByUserId(userId);
    }

    public UserSession get(String id) {
        return repository.findById(id).orElseThrow(() -> new IllegalArgumentException("không có session " + id));
    }

    public void delete(String id) {
        repository.deleteById(id);
    }

    /** Xem Spring Data lưu gì trong Redis cho một session. */
    public Map<String, Object> raw(String id) {
        UserSession s = get(id);
        String hashKey = "lab:sessions:" + id;
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("HGETALL " + hashKey, new TreeMap<>(redis.<String, String>opsForHash().entries(hashKey)));
        out.put("TTL " + hashKey, redis.getExpire(hashKey));
        out.put("SMEMBERS lab:sessions (mọi id)", redis.opsForSet().size("lab:sessions") + " phần tử");
        out.put("SMEMBERS lab:sessions:userId:" + s.userId(), redis.opsForSet().members("lab:sessions:userId:" + s.userId()));
        return out;
    }
}
