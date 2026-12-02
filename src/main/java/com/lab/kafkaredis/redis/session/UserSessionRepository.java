package com.lab.kafkaredis.redis.session;

import java.util.List;

import org.springframework.data.repository.CrudRepository;

public interface UserSessionRepository extends CrudRepository<UserSession, String> {

    List<UserSession> findByUserId(String userId);
}
