package com.enrichment.service.repository;

import com.enrichment.service.entity.OutboxEntity;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;

public interface OutboxRepository extends JpaRepository<OutboxEntity, Long> {

    /**
     * Locks a batch of unpublished rows so that, if multiple instances of
     * this service poll concurrently, each row is only picked up by one of
     * them (SKIP LOCKED lets other instances move on to different rows
     * instead of blocking).
     */
    @Query(value = """
            SELECT * FROM outbox
            WHERE published_at IS NULL
            ORDER BY id
            LIMIT :batchSize
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<OutboxEntity> lockNextBatch(@Param("batchSize") int batchSize);
}
