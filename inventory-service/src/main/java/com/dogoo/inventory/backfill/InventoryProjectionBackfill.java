package com.dogoo.inventory.backfill;

import com.dogoo.common.event.StockLevelChangedEvent;
import com.dogoo.inventory.projection.InventoryProjectionHandler;
import com.dogoo.inventory.repository.StockRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.UUID;

/**
 * Backfill Inventory read model (Redis + ES) từ write DB.
 * Chỉ chạy khi bật profile `backfill`.
 */
@Component
@Profile("backfill")
@RequiredArgsConstructor
@Slf4j
public class InventoryProjectionBackfill implements ApplicationRunner {

    private final StockRepository stockRepository;
    private final InventoryProjectionHandler projectionHandler;

    @Override
    public void run(ApplicationArguments args) {
        log.info("[InventoryBackfill] Start backfilling stock read model");

        int count = 0;
        for (var stock : stockRepository.findAll()) {
            StockLevelChangedEvent event = new StockLevelChangedEvent(
                    "backfill-stock-" + stock.getSku() + "-" + UUID.randomUUID(),
                    stock.getSku(),
                    stock.getQuantity(),
                    0,
                    null,
                    Instant.now()
            );
            projectionHandler.handleStockLevelChanged(event);
            count++;
        }

        log.info("[InventoryBackfill] Completed. stocks={}", count);
    }
}
