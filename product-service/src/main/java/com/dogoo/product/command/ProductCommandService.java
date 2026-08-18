package com.dogoo.product.command;

import com.dogoo.common.event.ProductCreatedEvent;
import com.dogoo.common.event.ProductDeletedEvent;
import com.dogoo.common.event.ProductUpdatedEvent;
import com.dogoo.product.entity.Product;
import com.dogoo.product.projection.ProductProjectionEventProducer;
import com.dogoo.product.repository.ProductRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.cache.annotation.CacheEvict;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.UUID;

/**
 * Command side của Product CQRS.
 * Xử lý write operations: create, update, delete product.
 * Giữ Redis cache-aside hiện tại, publish projection events.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class ProductCommandService {

    private final ProductRepository productRepository;
    private final ProductProjectionEventProducer projectionEventProducer;

    @Transactional
    @CacheEvict(value = "products", allEntries = true)
    public Product create(Product product) {
        Product saved = productRepository.save(product);
        log.info("[ProductCommandService] Created product id={} sku={}", saved.getId(), saved.getSku());

        ProductCreatedEvent event = new ProductCreatedEvent(
                UUID.randomUUID().toString(),
                saved.getId(),
                saved.getSku(),
                saved.getName(),
                saved.getCategory(),
                saved.getPrice(),
                Instant.now()
        );
        projectionEventProducer.publishProductCreated(event);

        return saved;
    }

    @Transactional
    @CacheEvict(value = "products", key = "#id")
    public Product update(Long id, Product updates) {
        Product existing = productRepository.findById(id)
                .orElseThrow(() -> new RuntimeException("Product not found: " + id));

        existing.setName(updates.getName());
        existing.setPrice(updates.getPrice());
        existing.setCategory(updates.getCategory());
        existing.setActive(updates.isActive());
        Product saved = productRepository.save(existing);
        log.info("[ProductCommandService] Updated product id={} sku={}", saved.getId(), saved.getSku());

        ProductUpdatedEvent event = new ProductUpdatedEvent(
                UUID.randomUUID().toString(),
                saved.getId(),
                saved.getSku(),
                saved.getName(),
                saved.getCategory(),
                saved.getPrice(),
                saved.isActive(),
                Instant.now()
        );
        projectionEventProducer.publishProductUpdated(event);

        return saved;
    }

    @Transactional
    @CacheEvict(value = "products", key = "#id")
    public void delete(Long id) {
        Product existing = productRepository.findById(id)
                .orElseThrow(() -> new RuntimeException("Product not found: " + id));

        productRepository.deleteById(id);
        log.info("[ProductCommandService] Deleted product id={} sku={}", id, existing.getSku());

        ProductDeletedEvent event = new ProductDeletedEvent(
                UUID.randomUUID().toString(),
                existing.getId(),
                existing.getSku(),
                Instant.now()
        );
        projectionEventProducer.publishProductDeleted(event);
    }
}
