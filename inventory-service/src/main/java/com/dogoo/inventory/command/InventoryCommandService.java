package com.dogoo.inventory.command;

import com.dogoo.common.event.StockLevelChangedEvent;
import com.dogoo.inventory.entity.ProcessedOrder;
import com.dogoo.inventory.entity.Stock;
import com.dogoo.inventory.projection.InventoryProjectionEventProducer;
import com.dogoo.inventory.repository.ProcessedOrderRepository;
import com.dogoo.inventory.repository.StockRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Command side của Inventory CQRS.
 * Xử lý write operations: seed stock, deduct stock.
 * Giữ nguyên idempotency (processed_orders) + optimistic locking (@Version).
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class InventoryCommandService {

    private final StockRepository stockRepository;
    private final ProcessedOrderRepository processedOrderRepository;
    private final InventoryProjectionEventProducer projectionEventProducer;

    @Transactional
    public Stock seedStock(String sku, Integer quantity) {
        Stock stock = stockRepository.findBySku(sku)
                .orElseGet(() -> {
                    Stock s = new Stock();
                    s.setSku(sku);
                    return s;
                });
        stock.setQuantity(quantity);
        Stock saved = stockRepository.save(stock);
        log.info("[InventoryCommandService] Seeded stock sku={} qty={}", sku, quantity);
        return saved;
    }

    @Transactional
    public boolean deductStock(Long orderId, List<String> skus, Integer qtyPerItem) {
        // --- IDEMPOTENCY CHECK ---
        if (processedOrderRepository.existsById(orderId)) {
            log.warn("[Inventory] Order {} already processed → skip (idempotency)", orderId);
            return true;
        }

        // --- CHECK + DEDUCT ---
        for (String sku : skus) {
            Stock stock = stockRepository.findBySku(sku)
                    .orElseThrow(() -> new RuntimeException("Stock not found: " + sku));

            if (stock.getQuantity() < qtyPerItem) {
                throw new RuntimeException("Insufficient stock for SKU " + sku
                        + ": available=" + stock.getQuantity() + " needed=" + qtyPerItem);
            }
            stock.setQuantity(stock.getQuantity() - qtyPerItem);
            stockRepository.save(stock);

            // Publish projection event per SKU
            publishStockChanged(stock, -qtyPerItem, orderId);
        }

        // --- MARK PROCESSED ---
        ProcessedOrder processed = new ProcessedOrder();
        processed.setOrderId(orderId);
        processed.setProcessedAt(Instant.now());
        processedOrderRepository.save(processed);

        return true;
    }

    private void publishStockChanged(Stock stock, Integer changedAmount, Long orderId) {
        StockLevelChangedEvent event = new StockLevelChangedEvent(
                UUID.randomUUID().toString(),
                stock.getSku(),
                stock.getQuantity(),
                changedAmount,
                orderId,
                Instant.now()
        );
        projectionEventProducer.publishStockLevelChanged(event);
    }
}
