package com.dogoo.product.backfill;

import com.dogoo.common.event.ProductCreatedEvent;
import com.dogoo.common.event.ProductUpdatedEvent;
import com.dogoo.product.projection.ProductProjectionHandler;
import com.dogoo.product.repository.ProductRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.UUID;

/**
 * Backfill Product read model (ES) từ write DB.
 * Chỉ chạy khi bật profile `backfill`.
 */
@Component
@Profile("backfill")
@RequiredArgsConstructor
@Slf4j
public class ProductProjectionBackfill implements ApplicationRunner {

    private final ProductRepository productRepository;
    private final ProductProjectionHandler projectionHandler;

    @Override
    public void run(ApplicationArguments args) {
        log.info("[ProductBackfill] Start backfilling product read model");

        int count = 0;
        for (var product : productRepository.findAll()) {
            ProductCreatedEvent createdEvent = new ProductCreatedEvent(
                    "backfill-product-created-" + product.getId() + "-" + UUID.randomUUID(),
                    product.getId(),
                    product.getSku(),
                    product.getName(),
                    product.getCategory(),
                    product.getPrice(),
                    Instant.now()
            );
            projectionHandler.handleProductCreated(createdEvent);

            ProductUpdatedEvent updatedEvent = new ProductUpdatedEvent(
                    "backfill-product-updated-" + product.getId() + "-" + UUID.randomUUID(),
                    product.getId(),
                    product.getSku(),
                    product.getName(),
                    product.getCategory(),
                    product.getPrice(),
                    product.isActive(),
                    Instant.now()
            );
            projectionHandler.handleProductUpdated(updatedEvent);
            count++;
        }

        log.info("[ProductBackfill] Completed. products={}", count);
    }
}
