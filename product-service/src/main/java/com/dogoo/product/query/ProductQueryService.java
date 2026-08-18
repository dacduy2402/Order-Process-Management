package com.dogoo.product.query;

import com.dogoo.product.entity.Product;
import com.dogoo.product.readmodel.ProductReadDocument;
import com.dogoo.product.readmodel.ProductSearchRepository;
import com.dogoo.product.repository.ProductRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.cache.annotation.Cacheable;
import org.springframework.stereotype.Service;

import java.util.List;

/**
 * Query side của Product CQRS.
 * Đọc từ ES read model, fallback PostgreSQL + Redis cache.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class ProductQueryService {

    private final ProductSearchRepository searchRepository;
    private final ProductRepository productRepository;

    @Cacheable(value = "products", key = "#id")
    public Product getById(Long id) {
        // Ưu tiên ES
        var doc = searchRepository.findById(id);
        if (doc.isPresent()) {
            log.debug("[ProductQueryService] Read from ES id={}", id);
            return mapToProduct(doc.get());
        }

        // Fallback PostgreSQL (cache miss → ghi vào Redis)
        log.warn("[ProductQueryService] Fallback to PostgreSQL for id={}", id);
        return productRepository.findById(id)
                .orElseThrow(() -> new RuntimeException("Product not found: " + id));
    }

    @Cacheable(value = "products", key = "'sku:' + #sku")
    public Product getBySku(String sku) {
        // Fallback PostgreSQL + Redis
        log.debug("[ProductQueryService] getBySku from PostgreSQL + Redis cache");
        return productRepository.findBySku(sku)
                .orElseThrow(() -> new RuntimeException("Product not found: " + sku));
    }

    public List<Product> search(String keyword) {
        // ES search
        var docs = searchRepository.findByNameContainingIgnoreCase(keyword);
        if (!docs.isEmpty()) {
            log.debug("[ProductQueryService] Search from ES keyword={} results={}", keyword, docs.size());
            return docs.stream().map(this::mapToProduct).toList();
        }

        // Fallback PostgreSQL
        log.warn("[ProductQueryService] Fallback to PostgreSQL search keyword={}", keyword);
        return productRepository.findByNameContainingIgnoreCase(keyword);
    }

    public List<Product> getAll() {
        // Fallback PostgreSQL
        return productRepository.findAll();
    }

    private Product mapToProduct(ProductReadDocument doc) {
        Product product = new Product();
        product.setId(doc.getProductId());
        product.setSku(doc.getSku());
        product.setName(doc.getName());
        product.setCategory(doc.getCategory());
        product.setPrice(doc.getPrice());
        product.setActive(doc.getActive() != null ? doc.getActive() : true);
        return product;
    }
}
