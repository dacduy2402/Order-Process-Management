package com.dogoo.product.controller;

import com.dogoo.common.dto.ApiResponse;
import com.dogoo.product.command.ProductCommandService;
import com.dogoo.product.dto.ProductRequest;
import com.dogoo.product.entity.Product;
import com.dogoo.product.query.ProductQueryService;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@RestController
@RequestMapping
@RequiredArgsConstructor
public class ProductController {

    private final ProductQueryService productQueryService;
    private final ProductCommandService productCommandService;

    /**
     * GET /products/{id} → Query side (ES read model, fallback PostgreSQL)
     */
    @GetMapping("/{id}")
    public ApiResponse<Product> getById(@PathVariable Long id) {
        return ApiResponse.ok(productQueryService.getById(id));
    }

    /**
     * GET /products/sku/{sku} → Query side
     */
    @GetMapping("/sku/{sku}")
    public ApiResponse<Product> getBySku(@PathVariable String sku) {
        return ApiResponse.ok(productQueryService.getBySku(sku));
    }

    /**
     * GET /products/search → Query side
     */
    @GetMapping("/search")
    public ApiResponse<List<Product>> search(@RequestParam String keyword) {
        return ApiResponse.ok(productQueryService.search(keyword));
    }

    /**
     * GET /products → Query side
     */
    @GetMapping
    public ApiResponse<List<Product>> getAll() {
        return ApiResponse.ok(productQueryService.getAll());
    }

    /**
     * POST /products → Command side
     */
    @PostMapping
    public ApiResponse<Product> create(@RequestBody ProductRequest request) {
        Product product = new Product();
        product.setSku(request.sku());
        product.setName(request.name());
        product.setCategory(request.category());
        product.setPrice(request.price());
        return ApiResponse.ok(productCommandService.create(product));
    }

    /**
     * PUT /products/{id} → Command side
     */
    @PutMapping("/{id}")
    public ApiResponse<Product> update(@PathVariable Long id, @RequestBody ProductRequest request) {
        Product updates = new Product();
        updates.setName(request.name());
        updates.setPrice(request.price());
        updates.setCategory(request.category());
        return ApiResponse.ok(productCommandService.update(id, updates));
    }

    /**
     * DELETE /products/{id} → Command side
     */
    @DeleteMapping("/{id}")
    public ApiResponse<Void> delete(@PathVariable Long id) {
        productCommandService.delete(id);
        return ApiResponse.ok(null);
    }

    @GetMapping("/health")
    public String health() {
        return "Product Service OK";
    }
}
