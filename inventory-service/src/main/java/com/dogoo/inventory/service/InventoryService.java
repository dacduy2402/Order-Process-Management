package com.dogoo.inventory.service;

import com.dogoo.inventory.entity.ProcessedOrder;
import com.dogoo.inventory.entity.Stock;
import com.dogoo.inventory.repository.ProcessedOrderRepository;
import com.dogoo.inventory.repository.StockRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.orm.ObjectOptimisticLockingFailureException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;

/**
 * Inventory service xử lý trừ tồn kho.
 *
 * 2 bài toán quan trọng được giải quyết:
 *
 * 1. IDEMPOTENCY: Nếu Kafka redeliver (consumer crash trước commit offset),
 *    không được trừ kho 2 lần. Giải pháp: check bảng processed_orders.
 *
 * 2. OPTIMISTIC LOCKING: Nếu 2 đơn hàng cùng tranh chấp 1 SKU,
 *    @Version ngăn ghi đè. Thất bại → throw → Kafka retry.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class InventoryService {

    private final StockRepository stockRepository;
    private final ProcessedOrderRepository processedOrderRepository;

    @Transactional
    public boolean deductStock(Long orderId, List<String> skus, Integer qtyPerItem) {
        // --- IDEMPOTENCY CHECK ---
        if (processedOrderRepository.existsById(orderId)) {
            log.warn("[Inventory] Order {} already processed → skip (idempotency)", orderId);
            return true; // đã xử lý rồi, coi như thành công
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
            // @Version sẽ tự throw ObjectOptimisticLockingFailureException nếu có race
            stockRepository.save(stock);
        }

        // --- MARK PROCESSED ---
        ProcessedOrder processed = new ProcessedOrder();
        processed.setOrderId(orderId);
        processed.setProcessedAt(Instant.now());
        processedOrderRepository.save(processed);

        return true;
    }
}
