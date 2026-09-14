package com.dogoo.order.controller;

import com.dogoo.common.dto.ApiResponse;
import com.dogoo.order.command.OrderCommandService;
import com.dogoo.order.dto.CreateOrderRequest;
import com.dogoo.order.entity.Order;
import com.dogoo.order.query.OrderQueryService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import lombok.RequiredArgsConstructor;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@RestController
@RequestMapping
@RequiredArgsConstructor
public class OrderController {

    private final OrderCommandService orderCommandService;
    private final OrderQueryService orderQueryService;

    /**
     * POST /api/orders  → Command side
     * Tạo đơn hàng → Saga bắt đầu → client theo dõi qua WebSocket
     */
    @PostMapping
    public ApiResponse<Order> createOrder(
            @RequestHeader("X-User-Id") String userId,
            @RequestBody CreateOrderRequest request) {
        return ApiResponse.ok(orderCommandService.createOrder(request));
    }

    /**
     * GET /api/orders/{id}  → Query side (read model, fallback write model)
     * Poll trạng thái đơn hàng (alternative khi không dùng WebSocket)
     */
    @GetMapping("/{id}")
    public ApiResponse<Order> getOrder(@PathVariable Long id) {
        return ApiResponse.ok(orderQueryService.getOrderById(id));
    }

    /**
     * GET /api/orders/queries/history?customerId=1  → Query side
     * Query string không thuộc path template; dùng @RequestParam.
     */
    @Operation(
            summary = "Get order history by customer",
            description = "Returns orders of a customer, newest first (createdAt DESC). Reads from CQRS read model and falls back to the write database."
    )
    @GetMapping("/queries/history")
    public ApiResponse<List<Order>> getOrderHistory(
            @Parameter(description = "Customer ID", example = "1", required = true)
            @RequestParam Long customerId) {
        return ApiResponse.ok(orderQueryService.getOrdersByCustomerId(customerId));
    }
}
