# CQRS Flow trong DoGoo Order System

> File này mô tả cách CQRS đang được áp dụng trong hệ thống sau khi tách luồng **Command** và **Query**.  
> Nội dung tập trung vào flow xử lý thực tế của Order, Inventory và Product service.

---

## Mục lục

1. [CQRS là gì?](#1-cqrs-là-gì)
2. [Vì sao hệ thống cần CQRS?](#2-vì-sao-hệ-thống-cần-cqrs)
3. [Kiến trúc CQRS tổng quan](#3-kiến-trúc-cqrs-tổng-quan)
4. [Các projection topic mới](#4-các-projection-topic-mới)
5. [Projection Event Envelope](#5-projection-event-envelope)
6. [Order CQRS Flow](#6-order-cqrs-flow)
7. [Inventory CQRS Flow](#7-inventory-cqrs-flow)
8. [Product CQRS Flow](#8-product-cqrs-flow)
9. [Query fallback và eventual consistency](#9-query-fallback-và-eventual-consistency)
10. [Backfill read model](#10-backfill-read-model)
11. [CQRS và Saga khác nhau như thế nào?](#11-cqrs-và-saga-khác-nhau-như-thế-nào)
12. [Tóm tắt toàn bộ flow](#12-tóm-tắt-toàn-bộ-flow)

---

## 1. CQRS là gì?

**CQRS** là viết tắt của **Command Query Responsibility Segregation**.

Ý tưởng chính:

```text
Command = ghi dữ liệu / thay đổi trạng thái hệ thống
Query   = đọc dữ liệu / lấy dữ liệu phục vụ hiển thị
```

Thay vì dùng cùng một service/repository/model cho cả ghi và đọc, CQRS tách thành hai phía:

```text
Client
  │
  ├─ POST/PUT/DELETE ──► Command side ──► Write DB
  │
  └─ GET/search ───────► Query side ────► Read Model
```

Trong hệ thống DoGoo:

- **Command side** xử lý nghiệp vụ chính và ghi vào database gốc của service.
- **Query side** đọc từ read model tối ưu cho truy vấn.
- **Projection** nhận event từ Kafka để đồng bộ write model sang read model.

---

## 2. Vì sao hệ thống cần CQRS?

Trước khi áp dụng CQRS, mỗi service thường dùng chung model cho cả đọc và ghi.

Ví dụ với Order:

```text
POST /api/orders/{id}  ──► OrderService ──► OrderRepository ──► order_db
GET  /api/orders/{id}  ──► OrderService ──► OrderRepository ──► order_db
```

Vấn đề:

- Logic ghi và đọc bị trộn chung trong một service.
- Query phải đọc trực tiếp từ write DB, khó tối ưu cho màn hình UI/search/report.
- Khi dữ liệu cần hiển thị theo format khác write entity, code mapping dễ phình to.
- Khó mở rộng sang Elasticsearch/Redis cho các use case đọc nhiều.

Sau khi áp dụng CQRS:

```text
POST /api/orders  ──► OrderCommandService ──► order_db ──► Kafka projection event
GET  /api/orders  ──► OrderQueryService ────► order_read_summary / Elasticsearch
```

Lợi ích:

- Ghi và đọc có trách nhiệm rõ ràng.
- Read model có thể thiết kế riêng cho UI/search.
- Có thể dùng Redis/Elasticsearch cho query mà không làm phức tạp command side.
- Hệ thống sẵn sàng mở rộng sang analytics/report/search nâng cao.

---

## 3. Kiến trúc CQRS tổng quan

```text
                       ┌─────────────────────────────┐
                       │      Client / React UI       │
                       └──────────────┬──────────────┘
                                      │
                         API Gateway / REST API
                                      │
             ┌────────────────────────┴────────────────────────┐
             │                                                 │
             ▼                                                 ▼
      Command endpoint                                  Query endpoint
   POST / PUT / DELETE                                      GET / search
             │                                                 │
             ▼                                                 ▼
   *CommandService                                  *QueryService
             │                                                 │
             ▼                                                 ▼
      Write Database                                  Read Model
 PostgreSQL service DB                       PostgreSQL / Redis / Elasticsearch
             │
             ▼
   Publish Projection Event
             │
             ▼
          Kafka topic
     order.events / inventory.events / product.events
             │
             ▼
      Projection Consumer
             │
             ▼
      Projection Handler
             │
             ▼
       Update Read Model
```

Điểm quan trọng:

- API bên ngoài vẫn giữ REST truyền thống.
- Client không cần biết nội bộ đang tách command/query.
- Controller chỉ route request đến đúng service nội bộ:
  - POST/PUT/DELETE → command side
  - GET/search → query side

---

## 4. Các projection topic mới

CQRS dùng Kafka để đồng bộ read model. Các topic này khác với Saga topic.

| Topic | Producer | Consumer group | Mục đích |
|---|---|---|---|
| `order.events` | `order-service` | `order-read-projection` | Sync Order read model |
| `inventory.events` | `inventory-service` | `inventory-read-projection` | Sync Inventory Redis + ES read model |
| `product.events` | `product-service` | `product-read-projection` | Sync Product ES read model |

Các Saga topic hiện tại vẫn giữ nguyên:

| Topic | Mục đích |
|---|---|
| `order.created` | Bắt đầu Saga tạo order |
| `inventory.deducted` | Inventory trừ kho thành công |
| `inventory.failed` | Inventory trừ kho thất bại |
| `invoice.generated` | Invoice tạo hóa đơn xong |

Như vậy hệ thống có hai nhóm event:

```text
Saga events       → điều phối nghiệp vụ liên service
Projection events → đồng bộ read model cho CQRS
```

---

## 5. Projection Event Envelope

Vì mỗi projection topic có thể chứa nhiều event type, hệ thống dùng envelope chung:

```java
public record ProjectionEventEnvelope(
        String eventId,
        String eventType,
        String aggregateId,
        Instant occurredAt,
        JsonNode payload
) {
}
```

Ví dụ message trên topic `product.events`:

```json
{
  "eventId": "8f5b0c9e-...",
  "eventType": "ProductUpdatedEvent",
  "aggregateId": "10",
  "occurredAt": "2026-08-12T08:00:00Z",
  "payload": {
    "eventId": "8f5b0c9e-...",
    "productId": 10,
    "sku": "LAPTOP-001",
    "name": "Laptop Gaming",
    "category": "Laptop",
    "price": 25000000,
    "active": true,
    "occurredAt": "2026-08-12T08:00:00Z"
  }
}
```

Lý do cần envelope:

- Kafka config đang tắt type headers.
- Một topic có thể có nhiều loại event.
- Consumer deserialize trước về `ProjectionEventEnvelope`.
- Sau đó dùng `eventType` để route sang event class cụ thể.

Flow xử lý trong projection consumer:

```text
Kafka message
  │
  ▼
ProjectionEventEnvelope
  │
  ├─ eventType = OrderCreatedEvent       → map payload sang OrderCreatedEvent
  ├─ eventType = OrderStatusChangedEvent → map payload sang OrderStatusChangedEvent
  └─ eventType khác                      → log warn, bỏ qua
```

---

## 6. Order CQRS Flow

### 6.1 Command side — tạo order

Client gọi API:

```http
POST /api/orders
Authorization: Bearer <jwt>
Content-Type: application/json

{
  "customerId": "1",
  "items": [
    { "productId": 1, "sku": "LAPTOP-001", "quantity": 1 }
  ]
}
```

Flow:

```text
Client
  │ POST /api/orders
  ▼
API Gateway
  │ validate JWT, inject X-User-Id
  ▼
OrderController
  │
  ▼
OrderCommandService.createOrder()
  │
  ├─ Lưu Order vào order_db
  │     status = PENDING
  │
  ├─ Publish Saga event
  │     topic: order.created
  │
  └─ Publish Projection event
        topic: order.events
        eventType: OrderCreatedEvent
```

Điểm quan trọng:

- `order.created` phục vụ Saga: Inventory, Invoice, Notification consume.
- `order.events` phục vụ CQRS: Order projection consumer cập nhật read model.
- Command side vẫn ghi vào PostgreSQL write DB trước.

### 6.2 Projection side — đồng bộ read model

```text
Kafka topic: order.events
  │
  ▼
OrderProjectionConsumer
  │
  ▼
OrderProjectionHandler
  │
  ├─ Upsert OrderReadSummary trong PostgreSQL
  │
  └─ Upsert OrderReadDocument trong Elasticsearch index `orders`
```

Read model của Order gồm:

| Read model | Công nghệ | Mục đích |
|---|---|---|
| `order_read_summary` | PostgreSQL | Query nhanh trạng thái/tóm tắt order |
| `orders` index | Elasticsearch | Search/query mở rộng sau này |

`OrderReadSummary` lưu các thông tin đọc nhanh:

```text
orderId
customerId
status
totalAmount
itemCount
inventoryDeducted
invoiceGenerated
createdAt
updatedAt
lastEventId
lastProjectedAt
```

### 6.3 Query side — lấy order

Client gọi:

```http
GET /api/orders/{id}
```

Flow:

```text
Client
  │ GET /api/orders/{id}
  ▼
OrderController
  │
  ▼
OrderQueryService.getOrderById(id)
  │
  ├─ Tìm trong OrderReadSummary
  │     └─ Nếu có → map sang Order và trả về
  │
  └─ Nếu không có → fallback OrderRepository
        └─ Đọc từ write DB
```

Fallback giúp hệ thống không lỗi nếu projection chưa kịp chạy.

### 6.4 Order status change projection

Khi Saga cập nhật trạng thái order:

```text
inventory.deducted + invoice.generated → COMPLETED
inventory.failed                       → FAILED
```

`OrderSagaService` publish thêm projection event:

```text
OrderStatusChangedEvent → topic order.events
```

Projection handler nhận event này và cập nhật trạng thái trong read model.

---

## 7. Inventory CQRS Flow

### 7.1 Command side — seed stock / deduct stock

Inventory có hai command chính:

```text
POST /stock                 → seedStock
Consume order.created Saga  → deductStock
```

Flow deduct stock trong Saga:

```text
Kafka topic: order.created
  │
  ▼
InventoryConsumer
  │
  ▼
InventoryCommandService.deductStock(orderId, skus, qty)
  │
  ├─ Check processed_orders để chống xử lý trùng
  │
  ├─ Kiểm tra tồn kho trong inventory_db
  │
  ├─ Trừ stock nếu đủ hàng
  │
  ├─ Publish Saga event
  │     inventory.deducted hoặc inventory.failed
  │
  └─ Publish Projection event
        topic: inventory.events
        eventType: StockLevelChangedEvent
```

### 7.2 Projection side — Redis + Elasticsearch

```text
Kafka topic: inventory.events
  │
  ▼
InventoryProjectionConsumer
  │
  ▼
InventoryProjectionHandler
  │
  ├─ Ghi Redis key: stock:availability:{sku}
  │
  └─ Upsert Elasticsearch index: inventory_stock
```

Redis read model:

```text
key: stock:availability:LAPTOP-001
value:
{
  "sku": "LAPTOP-001",
  "quantity": 15,
  "lastUpdated": "2026-08-12T08:00:00Z",
  "lastEventId": "..."
}
```

Elasticsearch document:

```text
index: inventory_stock
id: LAPTOP-001
fields:
  sku
  quantity
  lastUpdated
  lastEventId
  lastProjectedAt
```

### 7.3 Query side — lấy stock

Client gọi:

```http
GET /api/inventory/stock/{sku}
```

Flow:

```text
StockController
  │
  ▼
InventoryQueryService.getStock(sku)
  │
  ├─ Đọc Redis key stock:availability:{sku}
  │     └─ Nếu có → trả về ngay
  │
  └─ Nếu không có → fallback StockRepository
        └─ Đọc PostgreSQL inventory_db
```

Inventory dùng Redis vì stock availability là dữ liệu đọc thường xuyên, cần phản hồi nhanh.

---

## 8. Product CQRS Flow

### 8.1 Command side — create/update/delete product

Client gọi:

```http
POST /api/products
PUT /api/products/{id}
DELETE /api/products/{id}
```

Flow:

```text
ProductController
  │
  ▼
ProductCommandService
  │
  ├─ Ghi thay đổi vào product_db
  │
  ├─ Evict Redis cache-aside hiện có
  │
  └─ Publish Projection event vào product.events
```

Các event:

| Command | Event | Topic |
|---|---|---|
| Create product | `ProductCreatedEvent` | `product.events` |
| Update product | `ProductUpdatedEvent` | `product.events` |
| Delete product | `ProductDeletedEvent` | `product.events` |

### 8.2 Projection side — Elasticsearch products index

```text
Kafka topic: product.events
  │
  ▼
ProductProjectionConsumer
  │
  ▼
ProductProjectionHandler
  │
  ├─ ProductCreatedEvent → tạo ProductReadDocument
  ├─ ProductUpdatedEvent → cập nhật ProductReadDocument
  └─ ProductDeletedEvent → xóa ProductReadDocument
```

Read model:

```text
Elasticsearch index: products
id: productId
fields:
  productId
  sku
  name
  category
  price
  active
  createdAt
  lastEventId
  lastProjectedAt
```

### 8.3 Query side — get/search product

Client gọi:

```http
GET /api/products/{id}
GET /api/products/search?keyword=laptop
GET /api/products
GET /api/products/sku/{sku}
```

Flow:

```text
ProductController
  │
  ▼
ProductQueryService
  │
  ├─ getById(id): ưu tiên Elasticsearch, fallback PostgreSQL
  │
  ├─ search(keyword): ưu tiên Elasticsearch, fallback PostgreSQL
  │
  ├─ getBySku(sku): PostgreSQL + Redis cache-aside
  │
  └─ getAll(): PostgreSQL fallback/simple list
```

Product vẫn giữ Redis cache-aside hiện có cho một số query fallback, nhưng read model CQRS chính cho search là Elasticsearch.

---

## 9. Query fallback và eventual consistency

CQRS thường có **eventual consistency**.

Nghĩa là sau khi ghi xong, read model có thể chưa cập nhật ngay lập tức vì cần thời gian:

```text
Command write DB
  │
  ▼
Publish Kafka event
  │
  ▼
Consumer nhận event
  │
  ▼
Projection update read model
```

Trong khoảng thời gian rất ngắn giữa write DB và projection, query có thể chưa thấy dữ liệu mới ở read model.

Ví dụ:

```text
T1: Client POST /api/orders → order được lưu vào order_db
T2: Client gọi ngay GET /api/orders/{id}
T3: order.events chưa được consumer xử lý xong
T4: OrderReadSummary chưa có record
```

Để tránh lỗi, query service dùng fallback:

```text
Query read model
  │
  ├─ Có dữ liệu → trả từ read model
  │
  └─ Chưa có → fallback write repository
```

Lợi ích:

- Client không bị lỗi khi projection delay.
- Có thể rollout CQRS dần dần.
- Khi read model ổn định, có thể cân nhắc giảm/bỏ fallback cho một số endpoint.

---

## 10. Backfill read model

Khi hệ thống đã có dữ liệu cũ trong write DB, read model mới tạo sẽ chưa có dữ liệu.

Do đó cần **backfill**.

Backfill là quá trình:

```text
Đọc dữ liệu hiện có từ write DB
  │
  ▼
Tạo event hoặc gọi projection handler
  │
  ▼
Ghi vào read model
```

Trong hệ thống hiện tại có các runner:

| Service | Backfill runner | Read model được seed |
|---|---|---|
| Order | `OrderProjectionBackfill` | `order_read_summary`, `orders` ES index |
| Inventory | `InventoryProjectionBackfill` | Redis `stock:availability:{sku}`, `inventory_stock` ES index |
| Product | `ProductProjectionBackfill` | `products` ES index |

Backfill chỉ chạy khi bật profile:

```text
backfill
```

Ví dụ chạy Product backfill:

```bash
mvn -pl product-service spring-boot:run -Dspring-boot.run.profiles=backfill
```

Lý do không chạy backfill tự động mỗi startup:

- Tránh overwrite read model ngoài ý muốn.
- Tránh startup chậm.
- Cho phép chạy thủ công khi cần rebuild index/cache.

---

## 11. CQRS và Saga khác nhau như thế nào?

Hai cơ chế này cùng dùng Kafka nhưng phục vụ mục đích khác nhau.

| Tiêu chí | Saga | CQRS Projection |
|---|---|---|
| Mục tiêu | Điều phối nghiệp vụ nhiều service | Đồng bộ dữ liệu đọc |
| Ví dụ topic | `order.created`, `inventory.deducted` | `order.events`, `product.events` |
| Kết quả | Order được xử lý qua nhiều bước | Read model được cập nhật |
| Consumer | Service nghiệp vụ khác | Projection consumer cùng service hoặc read side |
| Khi lỗi | Có thể ảnh hưởng business flow | Chủ yếu ảnh hưởng dữ liệu đọc/search |

Ví dụ khi tạo order, cả Saga và CQRS cùng xảy ra:

```text
OrderCommandService.createOrder()
  │
  ├─ Publish order.created
  │     └─ Saga: inventory/invoice/notification xử lý nghiệp vụ
  │
  └─ Publish OrderCreatedEvent vào order.events
        └─ CQRS: cập nhật OrderReadSummary + Elasticsearch
```

Saga trả lời câu hỏi:

```text
Sau khi tạo order, các service khác cần làm gì?
```

CQRS projection trả lời câu hỏi:

```text
Sau khi dữ liệu thay đổi, read model cần cập nhật như thế nào?
```

---

## 12. Tóm tắt toàn bộ flow

```text
[Client / React UI / Swagger]
  │
  ├──────────────────────────────────────────┐
  │                                          │
  ▼                                          ▼
[Command API]                            [Query API]
POST / PUT / DELETE                      GET / search
  │                                          │
  ▼                                          ▼
*CommandService                         *QueryService
  │                                          │
  ├─ Validate business rule                  ├─ Read from read model
  ├─ Write PostgreSQL DB                     │    - PostgreSQL summary table
  ├─ Publish Saga event nếu cần              │    - Redis
  └─ Publish Projection event                │    - Elasticsearch
        │                                    │
        ▼                                    └─ Fallback write DB nếu chưa có dữ liệu
Kafka projection topic
order.events / inventory.events / product.events
        │
        ▼
*ProjectionConsumer
        │
        ▼
*ProjectionHandler
        │
        ├─ Check idempotency bằng lastEventId
        └─ Upsert/delete read model
```

Tóm lại:

- Command side chịu trách nhiệm ghi và phát event.
- Query side chịu trách nhiệm đọc từ read model tối ưu.
- Kafka projection event đồng bộ write model sang read model.
- Saga topic vẫn phục vụ nghiệp vụ liên service.
- Projection topic phục vụ CQRS read model.
- Fallback giúp giảm lỗi do eventual consistency.
- Backfill giúp seed read model từ dữ liệu cũ.

---

> Các hướng khai thác tiếp theo:
> - So sánh CQRS hiện tại với Event Sourcing.
> - Bổ sung Outbox Pattern để đảm bảo DB write và Kafka publish atomic hơn.
> - Thêm Dead Letter Queue cho projection consumer.
> - Tối ưu query/search Product bằng Elasticsearch query nâng cao.
> - Thêm endpoint admin để trigger backfill/rebuild index thủ công.
