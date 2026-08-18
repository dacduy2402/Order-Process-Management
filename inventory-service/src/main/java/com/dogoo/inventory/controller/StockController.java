package com.dogoo.inventory.controller;

import com.dogoo.common.dto.ApiResponse;
import com.dogoo.inventory.command.InventoryCommandService;
import com.dogoo.inventory.entity.Stock;
import com.dogoo.inventory.query.InventoryQueryService;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/stock")
@RequiredArgsConstructor
public class StockController {

    private final InventoryCommandService inventoryCommandService;
    private final InventoryQueryService inventoryQueryService;

    public record StockRequest(String sku, Integer quantity) {
    }

    /**
     * POST /stock → Command side
     */
    @PostMapping
    public ApiResponse<Stock> seedStock(@RequestBody StockRequest request) {
        return ApiResponse.ok(inventoryCommandService.seedStock(request.sku(), request.quantity()));
    }

    /**
     * GET /stock/{sku} → Query side (Redis read model, fallback PostgreSQL)
     */
    @GetMapping("/{sku}")
    public ApiResponse<Stock> getStock(@PathVariable String sku) {
        try {
            return ApiResponse.ok(inventoryQueryService.getStock(sku));
        } catch (RuntimeException e) {
            return ApiResponse.error("Stock not found for sku=" + sku);
        }
    }
}
