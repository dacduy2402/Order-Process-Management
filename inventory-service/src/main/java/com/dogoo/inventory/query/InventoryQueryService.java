package com.dogoo.inventory.query;

import com.dogoo.inventory.entity.Stock;
import com.dogoo.inventory.readmodel.StockAvailabilityCache;
import com.dogoo.inventory.readmodel.StockRedisRepository;
import com.dogoo.inventory.repository.StockRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

/**
 * Query side của Inventory CQRS.
 * Đọc từ Redis read model, fallback PostgreSQL nếu chưa có.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class InventoryQueryService {

    private final StockRedisRepository stockRedisRepository;
    private final StockRepository stockRepository;

    public Stock getStock(String sku) {
        // Ưu tiên read model Redis
        var cached = stockRedisRepository.findBySku(sku);
        if (cached.isPresent()) {
            log.debug("[InventoryQueryService] Read from Redis sku={}", sku);
            return mapToStock(cached.get());
        }

        // Fallback PostgreSQL
        log.warn("[InventoryQueryService] Fallback to PostgreSQL for sku={}", sku);
        return stockRepository.findBySku(sku)
                .orElseThrow(() -> new RuntimeException("Stock not found for sku=" + sku));
    }

    private Stock mapToStock(StockAvailabilityCache cache) {
        Stock stock = new Stock();
        stock.setSku(cache.sku());
        stock.setQuantity(cache.quantity());
        return stock;
    }
}
