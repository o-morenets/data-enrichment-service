package com.enrichment.service.repository;

import com.enrichment.service.entity.ResultEntity;
import org.springframework.data.jpa.repository.JpaRepository;

import java.util.Optional;
import java.util.UUID;

public interface ResultRepository extends JpaRepository<ResultEntity, Long> {

    Optional<ResultEntity> findByMessageId(UUID messageId);
}
