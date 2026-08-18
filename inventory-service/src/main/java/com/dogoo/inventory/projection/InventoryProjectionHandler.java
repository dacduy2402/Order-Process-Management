package com.dogoo.inventory.projection;

import com.dogoo.common.event.StockLevelChangedEvent;
import com.dogoo.inventory.readmodel.StockAvailabilityCache;
import com.dogoo.inventory.readmodel.StockReadDocument;
import com.dogoo.inventory.readmodel.StockRedisRepository;
import com.dogoo.inventory.readmodel.StockSearchRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;

/**
 * Projection handler cho Inventory read model.
 * Upsert Redis (StockAvailabilityCache) + ES (StockReadDocument).
 * Idempotency: check lastEventId.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class InventoryProjectionHandler {

    private final StockRedisRepository redisRepository;
    private final StockSearchRepository searchRepository;

    @Transactional
    public void handleStockLevelChanged(StockLevelChangedEvent event) {
        // Idempotency check vs Redis
        var existing = redisRepository.findBySku(event.sku());
        if (existing.isPresent() && existing.get().lastEventId() != null
                && existing.get().lastEventId().equals(event.eventId())) {
            log.debug("[InventoryProjection] Skip duplicate StockLevelChangedEvent id={}", event.eventId());
            return;
        }

        // Upsert Redis
        StockAvailabilityCache cache = new StockAvailabilityCache(
                event.sku(),
                event.newQuantity(),
                event.occurredAt(),
                event.eventId()
        );
        redisRepository.save(cache);
        log.info("[InventoryProjection] Projected StockLevelChangedEvent sku={} qty={}",
                event.sku(), event.newQuantity());

        // Sync ES
        StockReadDocument doc = new StockReadDocument();
        doc.setSku(event.sku());
        doc.setQuantity(event.newQuantity());
        doc.setLastUpdated(event.occurredAt());
        doc.setLastEventId(event.eventId());
        doc.setLastProjectedAt(Instant.now());
        searchRepository.save(doc);
    }
}
