package com.dogoo.product.projection;

import com.dogoo.common.event.ProductCreatedEvent;
import com.dogoo.common.event.ProductDeletedEvent;
import com.dogoo.common.event.ProductUpdatedEvent;
import com.dogoo.product.readmodel.ProductReadDocument;
import com.dogoo.product.readmodel.ProductSearchRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;

/**
 * Projection handler cho Product read model (ES).
 * Upsert/delete ProductReadDocument, có idempotency check.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class ProductProjectionHandler {

    private final ProductSearchRepository searchRepository;

    @Transactional
    public void handleProductCreated(ProductCreatedEvent event) {
        var existing = searchRepository.findById(event.productId()).orElse(null);
        if (existing != null && existing.getLastEventId() != null
                && existing.getLastEventId().equals(event.eventId())) {
            log.debug("[ProductProjection] Skip duplicate ProductCreatedEvent id={}", event.eventId());
            return;
        }

        ProductReadDocument doc = new ProductReadDocument();
        doc.setProductId(event.productId());
        doc.setSku(event.sku());
        doc.setName(event.name());
        doc.setCategory(event.category());
        doc.setPrice(event.price());
        doc.setActive(true);
        doc.setCreatedAt(event.occurredAt());
        doc.setLastEventId(event.eventId());
        doc.setLastProjectedAt(Instant.now());

        searchRepository.save(doc);
        log.info("[ProductProjection] Projected ProductCreatedEvent productId={}", event.productId());
    }

    @Transactional
    public void handleProductUpdated(ProductUpdatedEvent event) {
        var docOpt = searchRepository.findById(event.productId());
        if (docOpt.isEmpty()) {
            log.warn("[ProductProjection] ProductReadDocument not found for productId={}, create from update event", event.productId());
            ProductReadDocument doc = new ProductReadDocument();
            doc.setProductId(event.productId());
            applyUpdate(doc, event);
            searchRepository.save(doc);
            return;
        }

        ProductReadDocument doc = docOpt.get();

        // Idempotency check
        if (doc.getLastEventId() != null && doc.getLastEventId().equals(event.eventId())) {
            log.debug("[ProductProjection] Skip duplicate ProductUpdatedEvent id={}", event.eventId());
            return;
        }

        applyUpdate(doc, event);
        searchRepository.save(doc);
        log.info("[ProductProjection] Projected ProductUpdatedEvent productId={}", event.productId());
    }

    @Transactional
    public void handleProductDeleted(ProductDeletedEvent event) {
        searchRepository.deleteById(event.productId());
        log.info("[ProductProjection] Deleted ProductReadDocument productId={}", event.productId());
    }

    private void applyUpdate(ProductReadDocument doc, ProductUpdatedEvent event) {
        doc.setSku(event.sku());
        doc.setName(event.name());
        doc.setCategory(event.category());
        doc.setPrice(event.price());
        doc.setActive(event.active());
        doc.setLastEventId(event.eventId());
        doc.setLastProjectedAt(Instant.now());
    }
}
