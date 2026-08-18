package com.dogoo.product.service;

import com.dogoo.product.entity.Product;
import com.dogoo.product.repository.ProductRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.cache.annotation.CacheEvict;
import org.springframework.cache.annotation.Cacheable;
import org.springframework.stereotype.Service;

import java.util.List;

/**
 * Product service với Redis caching.
 *
 * Pattern: Cache-Aside
 * - @Cacheable: đọc từ cache trước, miss thì query DB rồi ghi vào cache
 * - @CacheEvict: xóa cache khi update/delete để tránh stale data
 */
@Service
@RequiredArgsConstructor
public class ProductService {

    private final ProductRepository productRepository;

    @Cacheable(value = "products", key = "#id")
    public Product getById(Long id) {
        return productRepository.findById(id)
                .orElseThrow(() -> new RuntimeException("Product not found: " + id));
    }

    @Cacheable(value = "products", key = "'sku:' + #sku")
    public Product getBySku(String sku) {
        return productRepository.findBySku(sku)
                .orElseThrow(() -> new RuntimeException("Product not found: " + sku));
    }

    public List<Product> search(String keyword) {
        return productRepository.findByNameContainingIgnoreCase(keyword);
    }

    public List<Product> getAll() {
        return productRepository.findAll();
    }

    @CacheEvict(value = "products", allEntries = true)
    public Product create(Product product) {
        return productRepository.save(product);
    }

    @CacheEvict(value = "products", key = "#id")
    public Product update(Long id, Product updates) {
        Product existing = getById(id);
        existing.setName(updates.getName());
        existing.setPrice(updates.getPrice());
        existing.setCategory(updates.getCategory());
        existing.setActive(updates.isActive());
        return productRepository.save(existing);
    }

    @CacheEvict(value = "products", key = "#id")
    public void delete(Long id) {
        productRepository.deleteById(id);
    }
}
