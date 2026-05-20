package com.example.cdcpipeline.order.outbox;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.Duration;
import java.time.Instant;

@Component
@RequiredArgsConstructor
@Slf4j
public class OutboxCleanupJob {

    private final OutboxEventRepository repository;

    @Value("${outbox.cleanup.retention-hours:168}")
    private long retentionHours;

    /**
     * Removes outbox rows older than the retention window. The retention must
     * be longer than the maximum expected Debezium downtime — otherwise rows
     * can be deleted before they are read from the WAL.
     */
    @Scheduled(cron = "${outbox.cleanup.cron:0 0 3 * * *}")
    @Transactional
    public void cleanup() {
        Instant cutoff = Instant.now().minus(Duration.ofHours(retentionHours));
        int deleted = repository.deleteOlderThan(cutoff);
        if (deleted > 0) {
            log.info("Outbox cleanup: deleted {} events older than {}", deleted, cutoff);
        }
    }
}
