package com.lab.kafkaredis.redis.session;

import java.time.Instant;

import org.springframework.data.annotation.Id;
import org.springframework.data.redis.core.RedisHash;
import org.springframework.data.redis.core.TimeToLive;
import org.springframework.data.redis.core.index.Indexed;

/**
 * R19 – Spring Data Redis Repository: entity lưu thành HASH "lab:sessions:{id}",
 * @Indexed tạo set chỉ mục "lab:sessions:userId:{userId}" để tìm theo userId.
 */
@RedisHash("lab:sessions")
public record UserSession(@Id String id, @Indexed String userId, String device, Instant createdAt,
                          @TimeToLive Long ttlSeconds) {}
