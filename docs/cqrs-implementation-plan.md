# Triển khai CQRS cho DoGoo Order System

> Tài liệu này mô tả kế hoạch áp dụng **CQRS (Command Query Responsibility Segregation)** cho hệ thống DoGoo Order System, nhằm thay thế cơ chế hiện tại đang dùng chung model/database cho cả đọc và ghi.  
> Mục tiêu chính: hiểu rõ CQRS trong ngữ cảnh dự án hiện tại, cách triển khai từng bước, tác động lên Kafka Saga, API, database, Redis, Elasticsearch và frontend.

---

## Mục lục

1. [CQRS là gì?](#1-cqrs-là-gì)
2. [Cơ chế hiện tại của dự án](#2-cơ-chế-hiện-tại-của-dự-án)
3. [Vì sao muốn thay bằng CQRS?](#3-vì-sao-muốn-thay-bằng-cqrs)
4. [Kiến trúc CQRS đề xuất](#4-kiến-trúc-cqrs-đề-xuất)
5. [Order Service theo CQRS](#5-order-service-theo-cqrs)
6. [Inventory Service theo CQRS](#6-inventory-service-theo-cqrs)
7. [Product Service theo CQRS](#7-product-service-theo-cqrs)
8. [Kafka trong kiến trúc CQRS](#8-kafka-trong-kiến-trúc-cqrs)
9. [CQRS có thay thế Saga không?](#9-cqrs-có-thay-thế-saga-không)
10. [Eventual Consistency](#10-eventual-consistency)
11. [Thiết kế API Command và Query](#11-thiết-kế-api-command-và-query)
12. [Thiết kế database/read model](#12-thiết-kế-databaseread-model)
13. [Idempotency cho Projection](#13-idempotency-cho-projection)
14. [Lộ trình triển khai từng phase](#14-lộ-trình-triển-khai-từng-phase)
15. [Migration dữ liệu cũ sang read model](#15-migration-dữ-liệu-cũ-sang-read-model)
16. [Testing và verification](#16-testing-và-verification)
17. [Monitoring](#17-monitoring)
18. [Trade-off khi dùng CQRS](#18-trade-off-khi-dùng-cqrs)
19. [Tóm tắt](#19-tóm-tắt)

---

## 1. CQRS là gì?

**CQRS** là viết tắt của:

```text
Command Query Responsibility Segregation
```

Nghĩa là: **tách trách nhiệm ghi dữ liệu và đọc dữ liệu thành hai phần riêng biệt**.

Trong mô hình truyền thống, cùng một service/model/repository/database thường xử lý cả:

- Ghi dữ liệu: create, update, delete
- Đọc dữ liệu: get by id, list, search, report

Ví dụ hiện tại:

```text
OrderController
  ├─ POST /orders      → OrderService.createOrder() → OrderRepository.save()
  └─ GET /orders/{id}  → OrderService.getOrder()    → OrderRepository.findById()
```

Cả command và query đều đi qua cùng một `OrderService`, cùng một `OrderRepository`, cùng một bảng `orders`.

Với CQRS, ta tách thành:

```text
Command Side                         Query Side
-------------                        ------------
Xử lý ghi dữ liệu                    Xử lý đọc dữ liệu
Validate business rules              Tối ưu cho truy vấn
Ghi vào Write DB                     Đọc từ Read DB / Cache / Search index
Publish event                        Nhận event và cập nhật projection
```

Sơ đồ tổng quát:

```text
Client
  │
  ├─ Command API: POST/PUT/DELETE
  │       │
  │       ▼
  │   Command Service
  │       │
  │       ▼
  │   Write Database
  │       │
  │       ▼
  │   Publish Event → Kafka
  │
  └─ Query API: GET/search/report
          │
          ▼
      Query Service
          │
          ▼
      Read Model / Redis / Elasticsearch
```

---

## 2. Cơ chế hiện tại của dự án

Hiện tại dự án **chưa dùng CQRS**.

Các service đang dùng cơ chế **unified model**, tức là cùng một model xử lý cả đọc và ghi.

### 2.1 Order Service hiện tại

File chính:

```text
order-service/src/main/java/com/dogoo/order/controller/OrderController.java
order-service/src/main/java/com/dogoo/order/service/OrderService.java
order-service/src/main/java/com/dogoo/order/repository/OrderRepository.java
order-service/src/main/java/com/dogoo/order/service/OrderSagaService.java
```

Controller hiện tại:

```java
@PostMapping
public ApiResponse<Order> createOrder(
        @RequestHeader("X-User-Id") String userId,
        @RequestBody CreateOrderRequest request) {
    return ApiResponse.ok(orderService.createOrder(request));
}

@GetMapping("/{id}")
public ApiResponse<Order> getOrder(@PathVariable Long id) {
    return ApiResponse.ok(orderService.getOrder(id));
}
```

Ý nghĩa:

```text
POST /orders      → ghi order
GET /orders/{id}  → đọc order
```

Cả hai đều dùng chung `OrderService`.

Trong `OrderService`:

```java
@Transactional
public Order createOrder(CreateOrderRequest request) {
    Order order = new Order();
    order.setCustomerId(request.customerId());
    order.setStatus(OrderStatus.PENDING);

    Order saved = orderRepository.save(order);

    orderEventProducer.publishOrderCreated(event);
    return saved;
}

public Order getOrder(Long id) {
    return orderRepository.findById(id)
            .orElseThrow(() -> new RuntimeException("Order not found: " + id));
}
```

Cùng một entity `Order`, cùng một repository `OrderRepository`, cùng một database `order_db`.

### 2.2 Inventory Service hiện tại

File chính:

```text
inventory-service/src/main/java/com/dogoo/inventory/service/InventoryService.java
inventory-service/src/main/java/com/dogoo/inventory/entity/Stock.java
inventory-service/src/main/java/com/dogoo/inventory/entity/ProcessedOrder.java
```

Inventory hiện xử lý:

- Consume `order.created`
- Check tồn kho
- Trừ kho
- Ghi `processed_orders` để chống xử lý trùng
- Publish `inventory.deducted` hoặc `inventory.failed`

Logic trừ kho hiện tại là write-heavy:

```java
@Transactional
public boolean deductStock(Long orderId, List<String> skus, Integer qtyPerItem) {
    if (processedOrderRepository.existsById(orderId)) {
        return true;
    }

    for (String sku : skus) {
        Stock stock = stockRepository.findBySku(sku)
                .orElseThrow(() -> new RuntimeException("Stock not found: " + sku));

        if (stock.getQuantity() < qtyPerItem) {
            throw new RuntimeException("Insufficient stock for SKU " + sku);
        }

        stock.setQuantity(stock.getQuantity() - qtyPerItem);
        stockRepository.save(stock);
    }

    processedOrderRepository.save(processed);
    return true;
}
```

Stock entity dùng `@Version` để optimistic locking. Điều này tốt cho consistency, nhưng nếu nhiều order cùng trừ một SKU, write DB có thể bị cạnh tranh cao.

### 2.3 Product Service hiện tại

Product Service hiện có Redis cache:

```java
@Cacheable(value = "products", key = "#id")
public Product getById(Long id) { ... }

@CacheEvict(value = "products", allEntries = true)
public Product create(Product product) { ... }
```

Đây là **Cache-Aside Pattern**, chưa phải CQRS đầy đủ.

Lý do:

- Redis chỉ là cache tạm
- Source of truth vẫn là PostgreSQL
- Không có read model riêng được sync bằng event
- Query vẫn chủ yếu dựa vào `ProductRepository`

---

## 3. Vì sao muốn thay bằng CQRS?

CQRS không bắt buộc cho mọi dự án. Nhưng trong hệ thống này, CQRS có thể hữu ích nếu muốn mở rộng theo hướng thực tế hơn.

### 3.1 Vấn đề của cơ chế hiện tại

#### 1. Read và write dùng chung DB

Nếu traffic tăng:

```text
Nhiều user đọc order status
Nhiều user search order history
Nhiều order mới được tạo
Nhiều consumer cập nhật trạng thái order
```

Tất cả cùng đánh vào `order_db`.

#### 2. Model ghi bị trộn với nhu cầu đọc

Entity `Order` hiện chứa cả:

- Dữ liệu nghiệp vụ: `customerId`, `status`, `totalAmount`, `items`
- Dữ liệu phục vụ Saga: `inventoryDeducted`, `invoiceGenerated`

Nếu UI cần hiển thị lịch sử order với:

- Tên sản phẩm
- Trạng thái invoice
- Trạng thái inventory
- Thông tin customer
- Timeline trạng thái

thì write model `Order` không còn đủ tối ưu cho query.

#### 3. Inventory có write contention

Stock update là operation nhạy cảm:

```text
Nhiều order cùng trừ SKU LAPTOP-001
```

Write side cần đảm bảo consistency bằng `@Version`, nhưng read side như check stock availability không nhất thiết phải đánh trực tiếp vào write DB.

#### 4. Search/report không tối ưu bằng JPA đơn giản

Các query như:

```text
Tìm order theo customer + status + date range
Tìm order chứa SKU X
Thống kê doanh thu theo ngày
Tìm sản phẩm theo keyword/category/price range
Báo cáo low-stock inventory
```

phù hợp hơn với Elasticsearch hoặc read table denormalized.

---

## 4. Kiến trúc CQRS đề xuất

### 4.1 Tổng quan

```text
                         ┌──────────────────┐
                         │      Client      │
                         │ React / Swagger  │
                         └────────┬─────────┘
                                  │
                      ┌───────────┴───────────┐
                      │                       │
                      ▼                       ▼
              Command API              Query API
          POST/PUT/DELETE                 GET
                      │                       │
                      ▼                       ▼
              Command Service          Query Service
                      │                       │
                      ▼                       ▼
               Write Model             Read Model
              PostgreSQL DB       PostgreSQL / Redis / ES
                      │                       ▲
                      ▼                       │
              Domain Events ───► Kafka ──────┘
```

### 4.2 Command Side

Command Side chịu trách nhiệm:

- Nhận command từ client hoặc Kafka consumer
- Validate business rule
- Ghi vào write database
- Publish domain event lên Kafka

Ví dụ command:

```text
CreateOrderCommand
CancelOrderCommand
DeductStockCommand
SeedStockCommand
GenerateInvoiceCommand
```

### 4.3 Query Side

Query Side chịu trách nhiệm:

- Nhận request đọc dữ liệu
- Đọc từ read model tối ưu
- Không chứa business logic phức tạp
- Không thay đổi trạng thái nghiệp vụ

Ví dụ query:

```text
GetOrderByIdQuery
SearchOrdersQuery
GetCustomerOrderHistoryQuery
GetStockAvailabilityQuery
GetLowStockReportQuery
SearchProductsQuery
```

### 4.4 Projection

Projection là thành phần sync dữ liệu từ write side sang read side.

```text
Command Service ghi DB
        │
        ▼
Publish event lên Kafka
        │
        ▼
Projection Consumer nhận event
        │
        ▼
Update Read Model
```

Ví dụ:

```text
OrderCreatedEvent
        │
        ▼
OrderReadProjection
        │
        ├─ insert order_read_summary trong PostgreSQL
        └─ index document vào Elasticsearch orders
```

---

## 5. Order Service theo CQRS

Order Service là nơi nên áp dụng CQRS rõ nhất vì nó có:

- Command tạo order
- Saga state update
- Query trạng thái order
- WebSocket realtime
- Nhu cầu order history/search/report trong tương lai

### 5.1 Order Command Side

Command Side giữ vai trò **source of truth**.

Package đề xuất:

```text
order-service/src/main/java/com/dogoo/order/command/
├── CreateOrderCommand.java
├── CancelOrderCommand.java
└── OrderCommandService.java
```

#### CreateOrderCommand

```java
public record CreateOrderCommand(
        Long customerId,
        List<OrderItemCommand> items
) {
}
```

#### OrderCommandService

Thay vì để `OrderService` vừa đọc vừa ghi, tách phần ghi sang `OrderCommandService`:

```java
@Service
@RequiredArgsConstructor
public class OrderCommandService {

    private final OrderRepository orderRepository;
    private final OrderEventProducer orderEventProducer;

    @Transactional
    public Order createOrder(CreateOrderCommand command) {
        Order order = new Order();
        order.setCustomerId(command.customerId());
        order.setStatus(OrderStatus.PENDING);

        // Build OrderItem từ command
        // Tính totalAmount

        Order saved = orderRepository.save(order);

        OrderCreatedEvent event = buildOrderCreatedEvent(saved);
        orderEventProducer.publishOrderCreated(event);

        return saved;
    }
}
```

Command Side vẫn dùng:

```text
orders
order_items
```

trong `order_db`.

### 5.2 Order Saga vẫn nằm ở Write Side

`OrderSagaService` hiện tại đang xử lý:

```java
public void onInventoryDeducted(Long orderId) {
    Order order = getOrder(orderId);
    order.setInventoryDeducted(true);
    checkCompletion(order);
    orderRepository.save(order);
    wsHandler.sendStatusUpdate(orderId, order.getStatus().name());
}
```

Khi áp dụng CQRS, phần này **vẫn thuộc Command/Write Side**.

Lý do:

- Saga update là thay đổi trạng thái thật của order
- `inventoryDeducted`, `invoiceGenerated`, `status` là state cần persist chính xác
- Read Model chỉ được update sau đó bằng event

Ta bổ sung publish event sau khi status thay đổi:

```java
@Transactional
public void onInventoryDeducted(Long orderId) {
    Order order = getOrder(orderId);
    order.setInventoryDeducted(true);
    checkCompletion(order);
    orderRepository.save(order);

    orderEventProducer.publishOrderStatusChanged(
            new OrderStatusChangedEvent(
                    UUID.randomUUID().toString(),
                    order.getId(),
                    order.getStatus().name(),
                    Instant.now()
            )
    );

    wsHandler.sendStatusUpdate(orderId, order.getStatus().name());
}
```

### 5.3 New Event: OrderStatusChangedEvent

Thêm event mới trong `common`:

```text
common/src/main/java/com/dogoo/common/event/OrderStatusChangedEvent.java
```

```java
public record OrderStatusChangedEvent(
        String eventId,
        Long orderId,
        String status,
        String reason,
        Instant occurredAt
) {
}
```

Event này dùng cho Read Projection, không nhất thiết dùng cho Saga.

### 5.4 Order Query Side

Package đề xuất:

```text
order-service/src/main/java/com/dogoo/order/query/
├── OrderQueryService.java
├── OrderReadSummary.java
├── OrderReadSummaryRepository.java
└── OrderReadDocument.java
```

Query Side không đọc từ `OrderRepository` nữa.

Thay vào đó:

```text
GET /orders/{id}
        │
        ▼
OrderQueryService
        │
        ├─ đọc order_read_summary từ PostgreSQL read table
        └─ hoặc đọc orders index từ Elasticsearch
```

### 5.5 Read Model 1: order_read_summary

Dùng cho query đơn giản như:

```text
GET /api/orders/queries/{orderId}
GET /api/orders/queries?customerId=1&status=COMPLETED
```

SQL đề xuất:

```sql
CREATE TABLE order_read_summary (
    order_id BIGINT PRIMARY KEY,
    customer_id BIGINT NOT NULL,
    status VARCHAR(50) NOT NULL,
    total_amount DECIMAL(19, 2),
    item_count INT,
    inventory_deducted BOOLEAN,
    invoice_generated BOOLEAN,
    created_at TIMESTAMP,
    updated_at TIMESTAMP,
    last_event_id VARCHAR(255),
    last_projected_at TIMESTAMP
);
```

Đây là read table riêng, có thể vẫn nằm trong `order_db`, nhưng về mặt logic nó thuộc Query Side.

### 5.6 Read Model 2: Elasticsearch orders index

Dùng cho query phức tạp:

```text
Tìm order theo keyword
Filter theo status/date/customer
Thống kê order theo ngày
Tìm order chứa SKU cụ thể
Hiển thị order history kèm product name
```

Document đề xuất:

```json
{
  "orderId": 1001,
  "customerId": 1,
  "status": "COMPLETED",
  "totalAmount": 2500.00,
  "createdAt": "2026-08-12T10:00:00Z",
  "updatedAt": "2026-08-12T10:00:03Z",
  "items": [
    {
      "productId": 1,
      "sku": "LAPTOP-001",
      "productName": "MacBook Pro M3",
      "quantity": 1,
      "unitPrice": 2500.00
    }
  ],
  "saga": {
    "inventoryDeducted": true,
    "invoiceGenerated": true
  }
}
```

### 5.7 Order Projection

Package đề xuất:

```text
order-service/src/main/java/com/dogoo/order/projection/
└── OrderReadProjection.java
```

Projection consume event:

```text
order.created
order.events
invoice.generated
inventory.deducted
inventory.failed
```

Tối thiểu nên consume:

```text
order.created       → tạo read model ban đầu
order.events        → cập nhật status
```

Ví dụ:

```java
@Component
@RequiredArgsConstructor
public class OrderReadProjection {

    private final OrderReadSummaryRepository readRepository;
    private final OrderSearchRepository searchRepository;

    @KafkaListener(topics = "order.created", groupId = "order-read-projection")
    public void onOrderCreated(OrderCreatedEvent event) {
        if (alreadyProcessed(event.eventId())) {
            return;
        }

        OrderReadSummary summary = new OrderReadSummary();
        summary.setOrderId(event.orderId());
        summary.setCustomerId(event.customerId());
        summary.setStatus("PENDING");
        summary.setTotalAmount(event.totalAmount());
        summary.setItemCount(event.items().size());
        summary.setLastEventId(event.eventId());

        readRepository.save(summary);

        // Đồng thời index vào Elasticsearch nếu cần
    }

    @KafkaListener(topics = "order.events", groupId = "order-read-projection")
    public void onOrderStatusChanged(OrderStatusChangedEvent event) {
        OrderReadSummary summary = readRepository.findById(event.orderId())
                .orElseThrow();

        if (event.eventId().equals(summary.getLastEventId())) {
            return;
        }

        summary.setStatus(event.status());
        summary.setLastEventId(event.eventId());
        summary.setLastProjectedAt(Instant.now());

        readRepository.save(summary);
    }
}
```

---

## 6. Inventory Service theo CQRS

Inventory là service nên áp dụng CQRS sớm vì có bài toán:

- Ghi cần chính xác tuyệt đối
- Đọc stock availability có thể rất nhiều
- Write DB không nên bị query đọc quá nhiều
- Có optimistic locking trên Stock

### 6.1 Inventory Command Side

Package đề xuất:

```text
inventory-service/src/main/java/com/dogoo/inventory/command/
├── DeductStockCommand.java
├── SeedStockCommand.java
└── InventoryCommandService.java
```

#### DeductStockCommand

```java
public record DeductStockCommand(
        Long orderId,
        List<OrderStockItem> items
) {
}
```

#### InventoryCommandService

Tách logic ghi hiện tại từ `InventoryService`:

```java
@Service
@RequiredArgsConstructor
public class InventoryCommandService {

    private final StockRepository stockRepository;
    private final ProcessedOrderRepository processedOrderRepository;
    private final InventoryEventProducer eventProducer;

    @Transactional
    public void deductStock(DeductStockCommand command) {
        if (processedOrderRepository.existsById(command.orderId())) {
            return;
        }

        for (OrderStockItem item : command.items()) {
            Stock stock = stockRepository.findBySku(item.sku())
                    .orElseThrow(() -> new RuntimeException("Stock not found"));

            if (stock.getQuantity() < item.quantity()) {
                eventProducer.publishInventoryFailed(...);
                return;
            }

            stock.setQuantity(stock.getQuantity() - item.quantity());
            stockRepository.save(stock);

            eventProducer.publishStockLevelChanged(
                    new StockLevelChangedEvent(
                            UUID.randomUUID().toString(),
                            stock.getSku(),
                            stock.getQuantity(),
                            -item.quantity(),
                            command.orderId(),
                            Instant.now()
                    )
            );
        }

        processedOrderRepository.save(new ProcessedOrder(command.orderId()));
        eventProducer.publishInventoryDeducted(...);
    }
}
```

### 6.2 New Event: StockLevelChangedEvent

Thêm vào `common`:

```text
common/src/main/java/com/dogoo/common/event/StockLevelChangedEvent.java
```

```java
public record StockLevelChangedEvent(
        String eventId,
        String sku,
        Integer newQuantity,
        Integer changedAmount,
        Long orderId,
        Instant occurredAt
) {
}
```

Event này không thay thế `inventory.deducted`. Nó phục vụ Query Side.

### 6.3 Inventory Query Side

Package đề xuất:

```text
inventory-service/src/main/java/com/dogoo/inventory/query/
├── InventoryQueryService.java
├── StockAvailabilityCache.java
└── StockSearchDocument.java
```

Query Side đọc từ:

```text
Redis        → stock availability nhanh
Elasticsearch → report/search inventory
PostgreSQL fallback → khi cache miss hoặc Redis down
```

### 6.4 Read Model 1: Redis stock availability

Redis key:

```text
stock:availability:{sku}
```

Value:

```json
{
  "sku": "LAPTOP-001",
  "quantity": 9,
  "lastUpdated": "2026-08-12T10:00:00Z",
  "lastEventId": "evt-123"
}
```

TTL đề xuất:

```text
60 seconds hoặc không TTL nếu projection đảm bảo update đầy đủ
```

### 6.5 Read Model 2: Elasticsearch inventory_stock index

Dùng cho:

```text
Low stock report
Inventory movement report
Search SKU/category
Dashboard tồn kho
```

Document:

```json
{
  "sku": "LAPTOP-001",
  "quantity": 9,
  "lastUpdated": "2026-08-12T10:00:00Z",
  "lastOrderId": 1001,
  "lastChangedAmount": -1
}
```

### 6.6 Inventory Projection

```java
@Component
@RequiredArgsConstructor
public class InventoryReadProjection {

    private final StockRedisRepository redisRepository;
    private final StockSearchRepository searchRepository;

    @KafkaListener(topics = "inventory.events", groupId = "inventory-read-projection")
    public void onStockLevelChanged(StockLevelChangedEvent event) {
        StockAvailabilityCache current = redisRepository.get(event.sku());

        if (current != null && event.eventId().equals(current.lastEventId())) {
            return;
        }

        redisRepository.set(
                event.sku(),
                event.newQuantity(),
                event.eventId(),
                event.occurredAt()
        );

        searchRepository.upsert(event);
    }
}
```

---

## 7. Product Service theo CQRS

Product Service hiện chưa cần CQRS ngay vì:

- CRUD đơn giản
- Đã có Redis cache
- Chưa có nghiệp vụ write phức tạp

Tuy nhiên, nếu muốn search sản phẩm tốt hơn, có thể áp dụng CQRS ở Phase 3.

### 7.1 Product Command Side

Giữ CRUD hiện tại:

```text
POST /api/products
PUT /api/products/{id}
DELETE /api/products/{id}
```

Command Side ghi vào `product_db`.

Sau khi ghi, publish event:

```text
product.created
product.updated
product.deleted
```

Event ví dụ:

```java
public record ProductUpdatedEvent(
        String eventId,
        Long productId,
        String sku,
        String name,
        String category,
        BigDecimal price,
        Boolean active,
        Instant occurredAt
) {
}
```

### 7.2 Product Query Side

Read model:

```text
Elasticsearch products index
Redis hot product cache
```

Dùng cho:

```text
Full-text search product name
Filter theo category
Filter theo price range
Autocomplete SKU/name
```

---

## 8. Kafka trong kiến trúc CQRS

Hiện tại Kafka đang dùng cho Saga.

CQRS sẽ dùng Kafka thêm một mục đích nữa: **sync read model**.

### 8.1 Existing Saga Topics giữ nguyên

| Topic | Producer | Consumer | Mục đích |
|---|---|---|---|
| `order.created` | order-service | inventory, invoice, notification | Bắt đầu Saga |
| `inventory.deducted` | inventory-service | order-service | Báo trừ kho thành công |
| `inventory.failed` | inventory-service | order-service | Báo trừ kho thất bại |
| `invoice.generated` | invoice-service | order-service | Báo tạo invoice thành công |

Các topic này **không nên xóa**.

### 8.2 New Projection Topics

Thêm topic phục vụ read model:

| Topic | Producer | Consumer | Mục đích |
|---|---|---|---|
| `order.events` | order-service | order-read-projection | Sync order status/read model |
| `inventory.events` | inventory-service | inventory-read-projection | Sync stock availability/read model |
| `product.events` | product-service | product-read-projection | Sync product search index |

### 8.3 Vì sao tách Saga topic và Projection topic?

Có hai cách:

#### Cách 1: Reuse topic cũ

Projection consume trực tiếp:

```text
order.created
inventory.deducted
invoice.generated
```

Ưu điểm:

- Ít topic hơn
- Đơn giản lúc đầu

Nhược điểm:

- Saga event và read model event bị trộn
- Sau này khó evolve schema
- Consumer projection phải hiểu nhiều event nghiệp vụ khác nhau

#### Cách 2: Tạo topic riêng cho projection

```text
order.events
inventory.events
product.events
```

Ưu điểm:

- Rõ trách nhiệm
- Dễ replay projection
- Dễ monitor projection lag
- Ít ảnh hưởng Saga

Khuyến nghị cho dự án này: **dùng topic riêng cho projection**, nhưng vẫn có thể reuse `order.created` để tạo read model ban đầu.

---

## 9. CQRS có thay thế Saga không?

**Không.**

CQRS và Saga giải quyết hai bài toán khác nhau.

| Pattern | Giải quyết bài toán gì? |
|---|---|
| Saga | Distributed transaction giữa nhiều service |
| CQRS | Tách đọc và ghi để tối ưu model, scale và query |

Trong dự án này:

```text
Saga vẫn xử lý flow tạo order:
order.created → inventory → invoice → order completed/failed
```

CQRS chỉ thay đổi cách hệ thống:

```text
Ghi dữ liệu ở đâu?
Đọc dữ liệu từ đâu?
Sync read model bằng event nào?
```

### Sau khi áp dụng CQRS

```text
Create Order Command
        │
        ▼
Order Write DB
        │
        ├─ publish order.created        → Saga consumers
        └─ publish/order project event  → Read projection
```

Saga vẫn chạy ở write side.

Read side chỉ phục vụ client query.

---

## 10. Eventual Consistency

Khi áp dụng CQRS, read model sẽ cập nhật **sau** write model một khoảng thời gian nhỏ.

Đây gọi là **eventual consistency**.

### Ví dụ

```text
T = 0ms    Client POST /orders/commands/create
T = 20ms   Order được lưu vào write DB
T = 30ms   Kafka nhận event order.created
T = 80ms   Projection update read model
T = 100ms  Client GET /orders/queries/{id} thấy dữ liệu
```

Nếu client đọc ở T = 40ms:

```text
Read model có thể chưa có order
```

### Cách xử lý read-after-write

#### Cách 1: WebSocket

Dự án đã có WebSocket:

```text
ws://localhost:8083/ws/orders/{orderId}
```

Sau khi tạo order, frontend subscribe WebSocket để nhận status mới.

Đây là cách phù hợp nhất với flow hiện tại.

#### Cách 2: Client retry

Frontend có thể poll vài lần:

```text
GET /api/orders/queries/{orderId}
retry mỗi 200ms, tối đa 5 lần
```

#### Cách 3: Command response trả trạng thái ban đầu

Sau khi tạo order, command endpoint trả:

```json
{
  "orderId": 1001,
  "status": "PENDING",
  "message": "Order accepted. Query model will be updated shortly."
}
```

Frontend hiển thị ngay trạng thái `PENDING`, sau đó chờ WebSocket/polling.

---

## 11. Thiết kế API Command và Query

Có hai cách thiết kế endpoint.

### 11.1 Cách rõ CQRS nhất

```text
POST /api/orders/commands/create
POST /api/orders/commands/{id}/cancel

GET  /api/orders/queries/{id}
GET  /api/orders/queries?customerId=1&status=COMPLETED
GET  /api/orders/queries/history?customerId=1
```

Ưu điểm:

- Nhìn endpoint là biết command hay query
- Phù hợp cho học CQRS
- Dễ debug

Nhược điểm:

- URL dài hơn
- Không hoàn toàn RESTful truyền thống

### 11.2 Cách giữ REST API bên ngoài

```text
POST /api/orders      → command side
GET  /api/orders/{id} → query side
GET  /api/orders      → query side
```

Bên trong controller tự route:

```text
POST → OrderCommandService
GET  → OrderQueryService
```

Ưu điểm:

- API đẹp hơn cho client
- Ít thay đổi frontend

Nhược điểm:

- Người học CQRS khó nhìn ra command/query split

### Khuyến nghị cho dự án này

Vì mục tiêu học microservices/CQRS, nên dùng cách rõ ràng:

```text
/api/orders/commands/*
/api/orders/queries/*
/api/inventory/commands/*
/api/inventory/queries/*
```

Sau này nếu muốn production-style hơn, có thể đổi sang RESTful facade.

---

## 12. Thiết kế database/read model

### 12.1 Write Database

Write DB vẫn là PostgreSQL hiện tại:

```text
order_db
inventory_db
product_db
invoice_db
```

Write DB dùng để:

- Đảm bảo transaction
- Enforce business rule
- Lưu source of truth
- Phục vụ Saga state

### 12.2 Read Database / Read Store

Read side có thể dùng nhiều loại store.

| Read Store | Dùng cho | Service |
|---|---|---|
| PostgreSQL read table | Query đơn giản, by id, list cơ bản | Order |
| Redis | Hot data, stock availability nhanh | Inventory, Product |
| Elasticsearch | Search/report/filter phức tạp | Order, Product, Inventory |

### 12.3 Vì sao không chỉ dùng một loại read DB?

CQRS cho phép mỗi read model tối ưu cho use case riêng.

Ví dụ:

```text
GET /orders/{id}
→ PostgreSQL read table đủ nhanh

GET /orders/search?keyword=laptop&status=COMPLETED&from=...
→ Elasticsearch phù hợp hơn

GET /inventory/stock/LAPTOP-001
→ Redis phù hợp vì cần cực nhanh
```

---

## 13. Idempotency cho Projection

Kafka thường đảm bảo **at-least-once delivery**.

Nghĩa là consumer có thể nhận lại cùng một event.

Nếu projection không idempotent, read model có thể bị sai.

### 13.1 Với PostgreSQL read table

Thêm field:

```sql
last_event_id VARCHAR(255)
last_projected_at TIMESTAMP
```

Khi consume event:

```java
if (event.eventId().equals(summary.getLastEventId())) {
    return;
}
```

### 13.2 Với Elasticsearch

Có thể dùng:

```text
document id = orderId
lastEventId field để tránh update trùng
```

Hoặc nếu lưu event log:

```text
document id = eventId
```

### 13.3 Với Redis

Value nên có:

```json
{
  "sku": "LAPTOP-001",
  "quantity": 9,
  "lastEventId": "evt-123",
  "lastUpdated": "2026-08-12T10:00:00Z"
}
```

Nếu nhận lại event cũ:

```text
same eventId → skip
older timestamp → skip
```

---

## 14. Lộ trình triển khai từng phase

Không nên chuyển toàn bộ hệ thống sang CQRS trong một lần.

Nên triển khai incremental.

---

### Phase 1: Inventory Service CQRS

**Lý do chọn trước:**

- Có write contention cao
- Read stock availability phù hợp với Redis
- Ít ảnh hưởng hơn Order Saga

#### Công việc

1. Tách `InventoryService` thành:

```text
InventoryCommandService
InventoryQueryService
```

2. Thêm event:

```text
StockLevelChangedEvent
```

3. Thêm Kafka topic:

```text
inventory.events
```

4. Sau khi deduct/seed stock thành công, publish `StockLevelChangedEvent`.

5. Tạo `InventoryReadProjection` consume `inventory.events`.

6. Projection cập nhật:

```text
Redis stock:availability:{sku}
Elasticsearch inventory_stock index
```

7. Tách controller:

```text
StockCommandController
StockQueryController
```

8. Frontend/API Gateway cập nhật route nếu cần.

#### Kết quả mong muốn

```text
Write stock → PostgreSQL write DB
Read stock  → Redis read model
Report      → Elasticsearch
```

#### Success criteria

```text
Redis cache hit rate > 80%
Stock query latency giảm > 50%
Không có sai lệch giữa Redis và PostgreSQL sau projection
```

---

### Phase 2: Order Service CQRS

**Lý do làm sau Inventory:**

- Order phức tạp hơn
- Có Saga
- Có WebSocket
- Có nhiều event phản hồi

#### Công việc

1. Tách `OrderService` thành:

```text
OrderCommandService
OrderQueryService
```

2. Giữ `OrderSagaService` ở write side.

3. Thêm event:

```text
OrderStatusChangedEvent
```

4. Thêm topic:

```text
order.events
```

5. Sau khi `OrderSagaService` update status, publish `OrderStatusChangedEvent`.

6. Tạo read table:

```text
order_read_summary
```

7. Tạo Elasticsearch index:

```text
orders
```

8. Tạo `OrderReadProjection` consume:

```text
order.created
order.events
```

9. Tách controller:

```text
OrderCommandController
OrderQueryController
```

10. Cập nhật frontend:

```text
Create order gọi command endpoint
Get order/search gọi query endpoint
```

#### Success criteria

```text
Projection lag p95 < 200ms
Order search query < 100ms
Saga completion không bị regression
WebSocket vẫn hoạt động bình thường
```

---

### Phase 3: Product Service CQRS

**Lý do phase cuối:**

- Hiện tại Product đã có Redis cache
- Chưa có nghiệp vụ ghi phức tạp
- CQRS chỉ cần nếu muốn search mạnh hơn

#### Công việc

1. Thêm event:

```text
ProductCreatedEvent
ProductUpdatedEvent
ProductDeletedEvent
```

2. Thêm topic:

```text
product.events
```

3. Tạo Elasticsearch index:

```text
products
```

4. Product projection sync product data vào Elasticsearch.

5. Search endpoint đọc từ Elasticsearch.

---

## 15. Migration dữ liệu cũ sang read model

Khi thêm read model, dữ liệu cũ trong write DB chưa có trong read DB.

Cần backfill.

### 15.1 Order backfill

```java
@Component
@RequiredArgsConstructor
public class OrderReadModelBackfill {

    private final OrderRepository orderRepository;
    private final OrderReadSummaryRepository readRepository;
    private final OrderSearchRepository searchRepository;

    public void backfill() {
        List<Order> orders = orderRepository.findAll();

        for (Order order : orders) {
            OrderReadSummary summary = mapToSummary(order);
            readRepository.save(summary);

            OrderReadDocument document = mapToDocument(order);
            searchRepository.save(document);
        }
    }
}
```

### 15.2 Inventory backfill

```java
@Component
@RequiredArgsConstructor
public class InventoryReadModelBackfill {

    private final StockRepository stockRepository;
    private final StockRedisRepository redisRepository;
    private final StockSearchRepository searchRepository;

    public void backfill() {
        List<Stock> stocks = stockRepository.findAll();

        for (Stock stock : stocks) {
            redisRepository.set(stock.getSku(), stock.getQuantity());
            searchRepository.save(mapToDocument(stock));
        }
    }
}
```

### 15.3 Dual-read/dual-write period

Trong giai đoạn migration, không nên switch ngay.

Quy trình an toàn:

```text
Week 1:
- Vẫn query từ cơ chế cũ
- Đồng thời chạy projection vào read model mới
- So sánh dữ liệu cũ/mới

Week 2:
- Cho một phần query đọc từ read model mới
- Monitor lỗi, latency, lag

Week 3:
- Chuyển toàn bộ query sang read model mới

Week 4:
- Xóa hoặc deprecated query cũ nếu ổn định
```

---

## 16. Testing và verification

### 16.1 Unit test Command Side

Test `OrderCommandService`:

```text
Given create order request
When createOrder(command)
Then save order vào write DB
And publish OrderCreatedEvent
```

Test `InventoryCommandService`:

```text
Given stock đủ hàng
When deductStock(command)
Then stock quantity giảm
And publish InventoryDeductedEvent
And publish StockLevelChangedEvent
```

### 16.2 Unit test Query Side

Test `OrderQueryService`:

```text
Given order_read_summary có data
When getOrderById(orderId)
Then trả đúng summary
```

Test `InventoryQueryService`:

```text
Given Redis có stock availability
When getStock(sku)
Then đọc từ Redis
```

Fallback test:

```text
Given Redis miss
When getStock(sku)
Then fallback PostgreSQL
```

### 16.3 Integration test Projection

Test tạo order:

```text
1. POST /api/orders/commands/create
2. Wait Kafka projection
3. Verify order_read_summary có record
4. Verify Elasticsearch orders có document
```

Test trừ kho:

```text
1. Seed stock = 10
2. Create order quantity = 1
3. Inventory consume order.created
4. Verify write DB stock = 9
5. Verify Redis stock:availability = 9
6. Verify Elasticsearch inventory_stock = 9
```

### 16.4 Load test

Test command:

```text
100 concurrent users tạo order
Measure: orders/sec, DB latency, Kafka publish latency
```

Test query:

```text
500 concurrent users query order/stock
Measure: p95 latency, Redis hit rate, Elasticsearch latency
```

Test projection lag:

```text
Publish 1000 events nhanh
Measure: thời gian read model sync xong
Target: p95 < 500ms
```

---

## 17. Monitoring

CQRS cần monitor thêm read projection.

### 17.1 Metrics quan trọng

| Metric | Ý nghĩa |
|---|---|
| Command latency | Thời gian xử lý ghi |
| Query latency | Thời gian xử lý đọc |
| Kafka consumer lag | Projection có bị chậm không |
| Projection error rate | Bao nhiêu event projection lỗi |
| Redis hit rate | Query stock/product có cache hiệu quả không |
| Elasticsearch query latency | Search/report có nhanh không |

### 17.2 Alert đề xuất

```text
Kafka consumer lag > 10,000 messages
Projection error rate > 0.1%
Redis unavailable > 2 phút
Elasticsearch unavailable > 2 phút
Order stuck PENDING > 5 phút
```

### 17.3 Log nên có

Projection log nên ghi:

```json
{
  "service": "order-service",
  "component": "OrderReadProjection",
  "eventId": "evt-123",
  "orderId": 1001,
  "action": "project_order_status",
  "status": "SUCCESS",
  "latencyMs": 35
}
```

---

## 18. Trade-off khi dùng CQRS

### 18.1 Lợi ích

| Lợi ích | Giải thích |
|---|---|
| Tối ưu đọc | Query đọc từ Redis/Elasticsearch/read table thay vì write DB |
| Tối ưu ghi | Write DB tập trung xử lý business transaction |
| Scale độc lập | Có thể scale query service nhiều instance hơn command service |
| Query phức tạp tốt hơn | Elasticsearch phù hợp search/report |
| Model rõ trách nhiệm | Command model không bị ép phục vụ UI query |
| Dễ mở rộng dashboard/report | Thêm read model mới bằng cách consume event |

### 18.2 Chi phí/độ phức tạp

| Chi phí | Giải thích |
|---|---|
| Code nhiều hơn | Command service, query service, projection, read model |
| Eventual consistency | Client có thể đọc dữ liệu chậm hơn write DB vài ms/giây |
| Cần monitor projection | Nếu projection chết, read model stale |
| Cần idempotency | Kafka có thể redeliver event |
| Cần migration/backfill | Dữ liệu cũ phải sync sang read model |
| Debug khó hơn | Một flow có thể đi qua DB + Kafka + Redis + Elasticsearch |

### 18.3 Khi nào không nên dùng CQRS?

Không nên áp dụng CQRS cho mọi service.

Trong dự án này:

```text
Auth Service          → không cần CQRS
Notification Service  → không cần CQRS
Invoice Service       → có thể chưa cần nếu chỉ tạo invoice đơn giản
```

CQRS phù hợp hơn cho:

```text
Order Service      → nhiều query/history/status/report
Inventory Service  → high read + write contention
Product Service    → nếu cần full-text search tốt
```

---

## 19. Tóm tắt

Hiện tại dự án dùng unified model:

```text
Controller → Service → Repository → Write DB
```

Sau khi áp dụng CQRS:

```text
Command Flow:
Client → Command API → Command Service → Write DB → Kafka Event

Query Flow:
Client → Query API → Query Service → Read Model

Projection Flow:
Kafka Event → Projection Consumer → Read Model
```

CQRS không thay thế Saga.

Saga vẫn xử lý distributed transaction:

```text
order.created → inventory → invoice → order completed/failed
```

CQRS bổ sung cách đọc/ghi rõ ràng hơn:

```text
Write side: xử lý nghiệp vụ, ghi state chính xác
Read side: tối ưu cho UI, search, report, dashboard
```

Thứ tự triển khai khuyến nghị:

```text
Phase 1: Inventory CQRS
Phase 2: Order CQRS
Phase 3: Product CQRS optional
```

Nếu triển khai đúng, hệ thống sẽ có:

- Query nhanh hơn
- Ghi ít bị ảnh hưởng bởi đọc
- Search/report tốt hơn
- Kiến trúc rõ ràng hơn
- Dễ mở rộng thêm dashboard/read model mới

Nhưng đổi lại cần chấp nhận:

- Code phức tạp hơn
- Eventual consistency
- Cần monitor Kafka projection
- Cần xử lý idempotency và backfill dữ liệu

---

## Gợi ý bước tiếp theo

Nếu muốn triển khai thật trong code, nên đi theo thứ tự:

1. Triển khai CQRS cho Inventory Service trước.
2. Thêm `StockLevelChangedEvent`.
3. Thêm `inventory.events` topic.
4. Tạo Redis read model cho stock availability.
5. Tách `InventoryCommandService` và `InventoryQueryService`.
6. Sau khi ổn định, mới chuyển sang Order Service.

Tài liệu liên quan:

- [Kafka & Saga Flow](kafka-saga-flow.md)
- [README tổng quan dự án](../README.md)
