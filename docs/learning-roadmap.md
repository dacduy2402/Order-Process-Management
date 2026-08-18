# DoGoo Order System — Learning Roadmap

> Roadmap thực hành microservices từ cơ bản → nâng cao.  
> Mỗi task có mục tiêu học rõ ràng, độ khó estimate, file cần sửa, pattern áp dụng.

---

## Kiến thức đã có trong dự án

### ✅ Patterns đã triển khai

- **Microservices Architecture** — 6 services (auth, product, order, inventory, invoice, notification)
- **API Gateway** — routing + JWT validation
- **Service Discovery** — Eureka
- **Event-Driven (Saga Choreography)** — Kafka, distributed transaction
- **Database-per-Service** — 5 PostgreSQL databases
- **Idempotent Consumer** — `processed_orders` table
- **Optimistic Locking** — `@Version` trên Stock entity
- **Cache-Aside** — Redis cho Product
- **WebSocket** — realtime order status push
- **CQRS (đã implement 80%)** — Command/Query separation, projection consumer

### 🔄 Patterns có document nhưng chưa hoàn thiện

- **CQRS full flow** — thiếu backfill runner, thiếu test projection idempotency
- **Circuit Breaker** — có Resilience4j dependency, chưa config
- **Outbox Pattern** — chưa có
- **DLQ (Dead Letter Queue)** — chưa config

### ❌ Patterns chưa có

- **Distributed Tracing** — chưa có Sleuth/Zipkin
- **Centralized Logging** — chưa có ELK stack
- **Rate Limiting** — Gateway chưa có
- **Health Check advanced** — có Actuator cơ bản, chưa readiness/liveness probe style
- **Config Server** — chưa có Spring Cloud Config
- **API Versioning** — chưa có
- **Saga Orchestration** — đang dùng Choreography
- **Multi-tenancy** — chưa có

---

## Task Categories

```
┌─────────────────────────────────────────┐
│  Level 1: WARMUP (1-3h mỗi task)        │  Làm quen codebase, sửa nhỏ
├─────────────────────────────────────────┤
│  Level 2: CORE (4-8h)                   │  Thêm feature trong service có sẵn
├─────────────────────────────────────────┤
│  Level 3: INTEGRATION (1-3 days)       │  Tích hợp pattern mới, ảnh hưởng nhiều service
├─────────────────────────────────────────┤
│  Level 4: ADVANCED (3-7 days)          │  Service/pattern phức tạp, production-grade
└─────────────────────────────────────────┘
```

---

## Level 1: WARMUP — Làm quen codebase

### Task 1.1: Thêm endpoint GET order history của customer

**Mục tiêu học:**
- Đọc và hiểu Order entity, repository
- Viết endpoint query đơn giản
- Test API qua Swagger

**Độ khó:** ⭐ (1-2h)

**Mô tả:**  
Thêm endpoint `GET /api/orders/queries/history?customerId=1` trả list order của customer đó, sort theo `createdAt` DESC.

**File cần sửa:**
```
order-service/src/main/java/com/dogoo/order/query/OrderQueryService.java
order-service/src/main/java/com/dogoo/order/controller/OrderController.java
```

**Acceptance criteria:**
- Endpoint trả list order theo customerId
- Sort mới nhất trước
- Swagger doc đầy đủ
- Response dùng `ApiResponse<List<Order>>`

**Kiến thức áp dụng:**
- Spring Data JPA query method
- `@GetMapping` + `@RequestParam`
- Swagger annotation

---

### Task 1.2: Thêm validation cho CreateOrderRequest

**Mục tiêu học:**
- Hiểu Bean Validation
- Tạo custom error response

**Độ khó:** ⭐ (1-2h)

**Mô tả:**  
Thêm validation cho `CreateOrderRequest`: customerId not null, items not empty, quantity > 0.

**File cần sửa:**
```
common/src/main/java/com/dogoo/common/dto/CreateOrderRequest.java
order-service/src/main/java/com/dogoo/order/controller/OrderController.java
```

**Acceptance criteria:**
- Dùng `@Valid` + `@NotNull`, `@NotEmpty`, `@Min`
- Return 400 khi validation fail
- Error message rõ ràng

**Kiến thức áp dụng:**
- Jakarta Validation API
- `@ControllerAdvice` exception handler (optional)

---

### Task 1.3: Thêm log cho Inventory projection consumer

**Mục tiêu học:**
- Hiểu Kafka consumer
- Thêm structured logging

**Độ khó:** ⭐ (1h)

**Mô tả:**  
Thêm log khi `InventoryProjectionConsumer` nhận event `StockLevelChangedEvent`, ghi: eventId, sku, quantity mới, latency projection.

**File cần sửa:**
```
inventory-service/src/main/java/com/dogoo/inventory/projection/InventoryProjectionConsumer.java
```

**Acceptance criteria:**
- Log level INFO
- Format: `"Projected stock: sku={}, quantity={}, eventId={}, latencyMs={}"`
- Đo latency từ `occurredAt` → now

**Kiến thức áp dụng:**
- Slf4j logger
- `Instant.now().toEpochMilli()`

---

### Task 1.4: Thêm Redis TTL config cho Product cache

**Mục tiêu học:**
- Hiểu Redis cache config
- Tùy chỉnh TTL

**Độ khó:** ⭐ (1-2h)

**Mô tả:**  
Hiện Redis cache Product không có TTL. Thêm TTL 5 phút cho cache entry.

**File cần sửa:**
```
product-service/src/main/java/com/dogoo/product/config/CacheConfig.java
product-service/src/main/resources/application.yml
```

**Acceptance criteria:**
- Cache expire sau 5 phút
- Test: tạo product, GET (cache hit), đợi 5 phút, GET lại (cache miss)

**Kiến thức áp dụng:**
- `RedisCacheConfiguration.entryTtl(Duration.ofMinutes(5))`

---

### Task 1.5: Thêm Swagger description cho Auth endpoints

**Mục tiêu học:**
- Viết API documentation tốt
- Swagger annotation

**Độ khó:** ⭐ (1h)

**Mô tả:**  
Thêm Swagger annotation cho `/api/auth/register` và `/api/auth/login`: description, example request/response, error code.

**File cần sửa:**
```
auth-service/src/main/java/com/dogoo/auth/controller/AuthController.java
```

**Acceptance criteria:**
- `@Operation(summary = "...", description = "...")`
- `@ApiResponse` cho 200, 400, 401
- Example request body

**Kiến thức áp dụng:**
- `@Operation`, `@ApiResponse`, `@Schema`

---

## Level 2: CORE — Thêm feature trong service

### Task 2.1: Thêm order cancel feature

**Mục tiêu học:**
- Thêm command mới
- Publish event mới
- Update Saga state

**Độ khó:** ⭐⭐ (4-6h)

**Mô tả:**  
Thêm endpoint `POST /api/orders/commands/{id}/cancel`. Chỉ cancel được order ở trạng thái `PENDING` hoặc `PROCESSING`. Sau khi cancel, publish event `order.cancelled` để Inventory hoàn trả stock.

**File cần tạo/sửa:**
```
common/src/main/java/com/dogoo/common/event/OrderCancelledEvent.java
order-service/src/main/java/com/dogoo/order/command/CancelOrderCommand.java
order-service/src/main/java/com/dogoo/order/command/OrderCommandService.java (thêm method)
order-service/src/main/java/com/dogoo/order/controller/OrderController.java (thêm endpoint)
inventory-service/src/main/java/com/dogoo/inventory/consumer/OrderConsumer.java (thêm listener)
inventory-service/src/main/java/com/dogoo/inventory/command/InventoryCommandService.java (thêm rollback method)
```

**Acceptance criteria:**
- Cancel order thành công → status `CANCELLED`
- Inventory consumer nhận `order.cancelled` → hoàn trả stock
- Không cancel được order đã `COMPLETED` hoặc `FAILED`
- Test end-to-end: tạo order → cancel → check stock hoàn trả

**Kiến thức áp dụng:**
- Event-driven compensation
- Idempotency cho rollback stock (check `processed_cancellations` table)

---

### Task 2.2: Thêm Product category filter + search

**Mục tiêu học:**
- Query phức tạp hơn
- Elasticsearch integration (nếu có)

**Độ khó:** ⭐⭐ (4-6h)

**Mô tả:**  
Thêm endpoint `GET /api/products/queries?category=Electronics&keyword=laptop&minPrice=1000&maxPrice=3000`.

Nếu chưa có Elasticsearch index cho Product, dùng JPA query trước. Nếu muốn thực hành CQRS đầy đủ, tạo Elasticsearch index.

**File cần sửa:**
```
product-service/src/main/java/com/dogoo/product/query/ProductQueryService.java
product-service/src/main/java/com/dogoo/product/controller/ProductController.java
product-service/src/main/java/com/dogoo/product/readmodel/ProductReadDocument.java (nếu dùng ES)
product-service/src/main/java/com/dogoo/product/readmodel/ProductSearchRepository.java (nếu dùng ES)
```

**Acceptance criteria:**
- Filter theo category
- Filter theo price range
- Search keyword trong name (contains)
- Pagination (optional)

**Kiến thức áp dụng:**
- JPA: `findByCategoryAndNameContainingAndPriceBetween`
- Elasticsearch: query DSL với bool filter

---

### Task 2.3: Thêm low-stock alert

**Mục tiêu học:**
- Query read model
- Cron job / scheduled task

**Độ khó:** ⭐⭐ (4-6h)

**Mô tả:**  
Thêm scheduled task chạy mỗi 5 phút, check stock có SKU nào dưới threshold (ví dụ 5). Nếu có, publish event `stock.low` để Notification Service gửi cảnh báo.

**File cần tạo/sửa:**
```
inventory-service/src/main/java/com/dogoo/inventory/scheduler/LowStockScheduler.java
inventory-service/src/main/java/com/dogoo/inventory/query/InventoryQueryService.java (thêm findLowStock method)
common/src/main/java/com/dogoo/common/event/StockLowEvent.java
notification-service/src/main/java/com/dogoo/notification/consumer/StockAlertConsumer.java
```

**Acceptance criteria:**
- Scheduler chạy mỗi 5 phút (`@Scheduled(fixedDelay = 300000)`)
- Query stock có quantity < threshold
- Publish `stock.low` event
- Notification consumer log alert

**Kiến thức áp dụng:**
- `@Scheduled`
- Kafka producer trong scheduled task

---

### Task 2.4: Thêm Actuator health check cho Kafka/Redis/Elasticsearch

**Mục tiêu học:**
- Spring Boot Actuator
- Custom health indicator

**Độ khó:** ⭐⭐ (3-4h)

**Mô tả:**  
Thêm custom health indicator cho Kafka producer/consumer, Redis, Elasticsearch trong các service liên quan.

Endpoint `/actuator/health` sẽ trả DOWN nếu Kafka/Redis/ES không available.

**File cần tạo/sửa:**
```
order-service/src/main/java/com/dogoo/order/health/KafkaHealthIndicator.java
inventory-service/src/main/java/com/dogoo/inventory/health/RedisHealthIndicator.java
product-service/src/main/java/com/dogoo/product/health/ElasticsearchHealthIndicator.java
*/src/main/resources/application.yml (enable actuator endpoints)
```

**Acceptance criteria:**
- `/actuator/health` show Kafka/Redis/ES status
- Status DOWN khi service không reach được
- Test: stop Kafka → check health → DOWN

**Kiến thức áp dụng:**
- `HealthIndicator` interface
- `Health.up()` / `Health.down()`

---

### Task 2.5: Thêm invoice PDF export (mock)

**Mục tiêu học:**
- Thêm logic business vào service đơn giản
- File generation

**Độ khó:** ⭐⭐ (4-6h)

**Mô tả:**  
Thêm endpoint `GET /api/invoices/{invoiceId}/pdf` trả PDF invoice (mock bằng text file hoặc dùng library đơn giản như iText).

**File cần sửa:**
```
invoice-service/src/main/java/com/dogoo/invoice/controller/InvoiceController.java
invoice-service/src/main/java/com/dogoo/invoice/service/InvoicePdfService.java
```

**Acceptance criteria:**
- Endpoint trả PDF file (hoặc text mock)
- PDF có: invoice id, order id, customer id, amount, date
- Content-Type: `application/pdf`

**Kiến thức áp dụng:**
- `ResponseEntity<byte[]>` với header `Content-Disposition: attachment`
- iText PDF library (optional)

---

## Level 3: INTEGRATION — Pattern mới, ảnh hưởng nhiều service

### Task 3.1: Triển khai CQRS backfill runner

**Mục tiêu học:**
- Data migration
- Command-line runner
- CQRS full loop

**Độ khó:** ⭐⭐⭐ (1-2 days)

**Mô tả:**  
Tạo backfill runner cho Order/Inventory/Product read model. Runner chạy với profile `backfill`, đọc toàn bộ data từ write DB, project vào read model (PostgreSQL read table + Redis + Elasticsearch).

**File cần tạo:**
```
order-service/src/main/java/com/dogoo/order/backfill/OrderReadModelBackfill.java
inventory-service/src/main/java/com/dogoo/inventory/backfill/InventoryReadModelBackfill.java
product-service/src/main/java/com/dogoo/product/backfill/ProductReadModelBackfill.java
```

**Acceptance criteria:**
- Runner implement `ApplicationRunner`
- Active khi profile `backfill`
- Backfill toàn bộ order/stock/product vào read model
- Log progress mỗi 100 records
- Idempotent (chạy lại không duplicate)

**Kiến thức áp dụng:**
- `@Profile("backfill")`
- Batch processing
- Projection logic reuse

**Command chạy:**
```bash
cd order-service
mvn spring-boot:run -Dspring-boot.run.profiles=backfill
```

---

### Task 3.2: Thêm Circuit Breaker cho Gateway → Service

**Mục tiêu học:**
- Resilience4j
- Circuit Breaker pattern

**Độ khó:** ⭐⭐⭐ (1-2 days)

**Mô tả:**  
Thêm Circuit Breaker vào API Gateway khi route request tới downstream service. Nếu service down, Gateway trả fallback response thay vì 503.

**File cần sửa:**
```
api-gateway/pom.xml (thêm resilience4j-spring-boot3)
api-gateway/src/main/resources/application.yml (config circuit breaker)
api-gateway/src/main/java/com/dogoo/gateway/filter/CircuitBreakerFilter.java
```

**Acceptance criteria:**
- Circuit OPEN sau 3 lần fail liên tiếp
- Fallback response: `{"success": false, "message": "Service temporarily unavailable"}`
- Test: stop product-service → GET /api/products → fallback thay vì 503

**Kiến thức áp dụng:**
- Resilience4j Circuit Breaker
- Gateway filter factory
- `spring.cloud.gateway.routes[].filters: CircuitBreaker`

---

### Task 3.3: Thêm Distributed Tracing (Sleuth + Zipkin)

**Mục tiêu học:**
- Trace request qua nhiều service
- Zipkin UI

**Độ khó:** ⭐⭐⭐ (1-2 days)

**Mô tả:**  
Thêm Spring Cloud Sleuth + Zipkin vào toàn bộ service. Trace ID tự động inject vào log và Kafka message header.

**File cần sửa:**
```
pom.xml (parent hoặc mỗi service: spring-cloud-starter-sleuth, zipkin)
docker-compose.yml (thêm Zipkin container)
*/src/main/resources/application.yml (config zipkin endpoint)
*/src/main/resources/logback-spring.xml (thêm traceId vào log pattern)
```

**Acceptance criteria:**
- Zipkin UI http://localhost:9411
- Mỗi request có trace ID
- Trace span qua Gateway → Service → Kafka → Consumer
- Log có traceId, spanId

**Kiến thức áp dụng:**
- Spring Cloud Sleuth (auto-instrumentation)
- Zipkin exporter
- Kafka header propagation

**Docker Compose:**
```yaml
zipkin:
  image: openzipkin/zipkin
  ports:
    - "9411:9411"
```

---

### Task 3.4: Thêm API Rate Limiting cho Gateway

**Mục tiêu học:**
- Rate limiting pattern
- Redis-based rate limiter

**Độ khó:** ⭐⭐⭐ (1-2 days)

**Mô tả:**  
Thêm rate limiter vào API Gateway: giới hạn mỗi user (theo JWT userId) chỉ được gọi tối đa 100 request/phút.

**File cần sửa:**
```
api-gateway/pom.xml (thêm spring-boot-starter-data-redis-reactive)
api-gateway/src/main/resources/application.yml (config rate limit)
api-gateway/src/main/java/com/dogoo/gateway/filter/RateLimitFilter.java
```

**Acceptance criteria:**
- Rate limit theo `X-User-Id` (sau JWT filter)
- 100 req/min per user
- Vượt limit trả 429 Too Many Requests
- Dùng Redis sliding window hoặc token bucket

**Kiến thức áp dụng:**
- Redis incr + expire
- Gateway filter order (sau JwtAuthFilter)

---

### Task 3.5: Thêm Outbox Pattern cho Order Service

**Mục tiêu học:**
- Transactional outbox
- At-least-once delivery guarantee

**Độ khó:** ⭐⭐⭐⭐ (2-3 days)

**Mô tả:**  
Thay vì publish Kafka event trực tiếp sau `orderRepository.save()`, ghi event vào bảng `outbox` trong cùng transaction. Tạo background worker đọc outbox, publish Kafka, rồi đánh dấu `published = true`.

**File cần tạo:**
```
order-service/src/main/java/com/dogoo/order/outbox/OutboxEvent.java (entity)
order-service/src/main/java/com/dogoo/order/outbox/OutboxRepository.java
order-service/src/main/java/com/dogoo/order/outbox/OutboxPublisher.java (scheduler)
order-service/src/main/java/com/dogoo/order/command/OrderCommandService.java (sửa: ghi outbox thay vì publish trực tiếp)
```

**Acceptance criteria:**
- Ghi order + outbox event trong cùng transaction
- Scheduler chạy mỗi 5s, poll unpublished events
- Publish Kafka, update `published = true`
- Test: tạo order, stop Kafka trước khi publish → event vẫn lưu outbox → start Kafka → event được publish

**Kiến thức áp dụng:**
- Transactional Outbox Pattern
- `@Scheduled` polling
- `@Transactional` boundary

---

## Level 4: ADVANCED — Service/pattern phức tạp

### Task 4.1: Thêm Payment Service + Saga Orchestration

**Mục tiêu học:**
- Saga Orchestrator pattern
- Thêm service mới
- Saga state machine

**Độ khó:** ⭐⭐⭐⭐⭐ (5-7 days)

**Mô tả:**  
Thêm Payment Service xử lý thanh toán order. Thay đổi Saga từ Choreography sang Orchestration: Order Service làm orchestrator, điều phối tuần tự Inventory → Payment → Invoice.

Nếu Payment fail, rollback Inventory.

**File cần tạo:**
```
payment-service/ (service mới hoàn chỉnh: pom.xml, application.yml, PaymentServiceApplication)
payment-service/.../entity/Payment.java
payment-service/.../command/ProcessPaymentCommand.java
payment-service/.../service/PaymentService.java
common/.../event/PaymentProcessedEvent.java, PaymentFailedEvent.java
order-service/.../saga/OrderSagaOrchestrator.java (orchestrator mới)
```

**File cần sửa:**
```
docker-compose.yml (thêm payment_db)
eureka-server (payment-service sẽ đăng ký)
api-gateway (route /api/payments)
order-service/.../saga/OrderSagaService.java (refactor hoặc deprecated)
```

**Acceptance criteria:**
- Saga flow: Order → Inventory → Payment → Invoice
- Payment success → order COMPLETED
- Payment fail → rollback Inventory, order FAILED
- Orchestrator track state: PENDING_INVENTORY, PENDING_PAYMENT, PENDING_INVOICE, COMPLETED, FAILED
- Test: mock payment fail → inventory rollback

**Kiến thức áp dụng:**
- Saga Orchestration vs Choreography
- State machine
- Compensation flow

---

### Task 4.2: Thêm Multi-Tenancy (tenant-per-schema)

**Mục tiêu học:**
- Multi-tenancy architecture
- Dynamic datasource routing

**Độ khó:** ⭐⭐⭐⭐⭐ (5-7 days)

**Mô tả:**  
Hỗ trợ nhiều tenant (công ty/organization). Mỗi tenant có schema riêng trong cùng PostgreSQL database.

JWT chứa `tenantId`. Gateway inject `X-Tenant-Id` header. Service route query/write tới schema `tenant_{tenantId}`.

**File cần sửa:**
```
auth-service/.../entity/User.java (thêm tenantId)
auth-service/.../service/JwtService.java (thêm tenantId vào token claims)
api-gateway/.../filter/JwtAuthFilter.java (thêm X-Tenant-Id header)
order-service/.../config/TenantDataSourceConfig.java (dynamic datasource routing)
order-service/.../interceptor/TenantInterceptor.java (set tenant context)
*/src/main/resources/application.yml (multi-datasource config)
```

**Acceptance criteria:**
- JWT có claim `tenantId`
- Gateway inject `X-Tenant-Id`
- Service tự động route query tới schema `tenant_1`, `tenant_2`
- Tenant A không thấy data của Tenant B

**Kiến thức áp dụng:**
- `AbstractRoutingDataSource`
- `ThreadLocal` tenant context
- Flyway per-schema migration

---

### Task 4.3: Thêm GraphQL API cho Order/Product query

**Mục tiêu học:**
- GraphQL vs REST
- Schema design
- DataLoader (N+1 problem)

**Độ khó:** ⭐⭐⭐⭐ (3-5 days)

**Mô tả:**  
Thêm GraphQL endpoint bên cạnh REST. Client có thể query order + items + product details trong một request.

**File cần tạo:**
```
order-service/pom.xml (thêm spring-boot-starter-graphql)
order-service/src/main/resources/graphql/schema.graphqls
order-service/src/main/java/com/dogoo/order/graphql/OrderQueryResolver.java
order-service/src/main/java/com/dogoo/order/graphql/ProductDataLoader.java
```

**Schema ví dụ:**
```graphql
type Query {
  order(id: ID!): Order
  orders(customerId: ID!): [Order!]!
}

type Order {
  id: ID!
  customerId: ID!
  status: String!
  items: [OrderItem!]!
}

type OrderItem {
  productId: ID!
  product: Product
  quantity: Int!
}

type Product {
  id: ID!
  name: String!
  price: Float!
}
```

**Acceptance criteria:**
- GraphQL endpoint `/graphql`
- Query order với nested product
- Dùng DataLoader tránh N+1
- GraphiQL UI http://localhost:8083/graphiql

**Kiến thức áp dụng:**
- GraphQL schema
- `@QueryMapping`
- DataLoader pattern

---

### Task 4.4: Thêm Event Sourcing cho Order aggregate

**Mục tiêu học:**
- Event Sourcing pattern
- Event store
- Replay events

**Độ khó:** ⭐⭐⭐⭐⭐ (7+ days)

**Mô tả:**  
Thay đổi Order Service từ state-based sang event-sourced: không lưu trạng thái order trực tiếp, mà lưu stream events. Trạng thái order được rebuild từ events.

**File cần tạo:**
```
order-service/.../eventsourcing/OrderEvent.java (base class)
order-service/.../eventsourcing/OrderCreatedEvent.java
order-service/.../eventsourcing/InventoryDeductedEvent.java
order-service/.../eventsourcing/OrderCompletedEvent.java
order-service/.../eventsourcing/EventStore.java
order-service/.../eventsourcing/OrderAggregate.java
order-service/.../command/OrderCommandHandler.java (apply events)
```

**Bảng event store:**
```sql
CREATE TABLE order_events (
    event_id VARCHAR(255) PRIMARY KEY,
    aggregate_id BIGINT NOT NULL,
    event_type VARCHAR(255) NOT NULL,
    event_data JSONB NOT NULL,
    version INT NOT NULL,
    occurred_at TIMESTAMP NOT NULL
);
```

**Acceptance criteria:**
- Tạo order → append `OrderCreatedEvent` vào event store
- Saga update → append `InventoryDeductedEvent`, `OrderCompletedEvent`
- Query order → replay events để rebuild state
- Snapshot sau 10 events (optional)

**Kiến thức áp dụng:**
- Event Sourcing
- CQRS + Event Sourcing (full CQRS/ES)
- Event versioning
- Snapshot pattern

---

### Task 4.5: Thêm Admin Dashboard Service (separate UI service)

**Mục tiêu học:**
- BFF (Backend for Frontend) pattern
- Aggregation service
- Admin role-based access

**Độ khó:** ⭐⭐⭐⭐ (4-6 days)

**Mô tả:**  
Tạo Admin Dashboard Service riêng, gọi nhiều service để aggregate data cho admin UI:
- Tổng order hôm nay
- Top 10 sản phẩm bán chạy
- Low stock alert
- Danh sách user

**File cần tạo:**
```
admin-dashboard-service/ (service mới)
admin-dashboard-service/.../controller/DashboardController.java
admin-dashboard-service/.../service/DashboardAggregationService.java
admin-dashboard-service/.../client/OrderServiceClient.java (Feign hoặc RestTemplate)
admin-dashboard-service/.../client/ProductServiceClient.java
admin-dashboard-service/.../client/InventoryServiceClient.java
```

**Acceptance criteria:**
- Endpoint `GET /api/admin/dashboard/summary`
- Response aggregate từ 3+ service
- Chỉ user có role ADMIN mới gọi được (check JWT role)
- Parallel call để giảm latency (CompletableFuture)

**Kiến thức áp dụng:**
- BFF pattern
- Spring Cloud OpenFeign
- `CompletableFuture.allOf()`
- Role-based access control

---

## Phụ lục: Skill tree

```
Microservices Foundation
├─ Service Discovery (Eureka) ✅
├─ API Gateway ✅
├─ Database per Service ✅
└─ REST API ✅

Event-Driven Architecture
├─ Kafka Pub/Sub ✅
├─ Saga Choreography ✅
├─ Saga Orchestration ⏳ (Task 4.1)
├─ Idempotent Consumer ✅
└─ Event Sourcing ⏳ (Task 4.4)

CQRS
├─ Command/Query Separation ✅ (80%)
├─ Projection Consumer ✅
├─ Read Model (PostgreSQL/Redis/ES) ✅
├─ Backfill ⏳ (Task 3.1)
└─ Event Sourcing + CQRS ⏳ (Task 4.4)

Resilience
├─ Optimistic Locking ✅
├─ Circuit Breaker ⏳ (Task 3.2)
├─ Rate Limiting ⏳ (Task 3.4)
└─ Retry + DLQ ❌

Data Consistency
├─ Saga ✅
├─ Idempotency ✅
├─ Outbox Pattern ⏳ (Task 3.5)
└─ Event Sourcing ⏳ (Task 4.4)

Observability
├─ Structured Logging ⏳ (Task 1.3)
├─ Health Check ⏳ (Task 2.4)
├─ Distributed Tracing ⏳ (Task 3.3)
└─ Metrics (Prometheus/Grafana) ❌

Security
├─ JWT Authentication ✅
├─ Gateway Auth Filter ✅
├─ Role-based Access ⏳ (Task 4.5)
└─ Multi-tenancy ⏳ (Task 4.2)

Advanced Patterns
├─ Multi-tenancy ⏳ (Task 4.2)
├─ GraphQL ⏳ (Task 4.3)
├─ BFF ⏳ (Task 4.5)
└─ CQRS/ES full ⏳ (Task 4.4)
```

---

## Cách dùng roadmap này

### Bước 1: Chọn task theo level

Nếu mới làm quen:
```
Level 1 → 1.1, 1.2, 1.3, 1.4, 1.5 (tuần tự hoặc random)
```

Nếu đã quen codebase:
```
Level 2 → 2.1 (cancel order), 2.2 (search), 2.3 (scheduler)
```

Nếu muốn học pattern mới:
```
Level 3 → 3.1 (CQRS backfill), 3.2 (Circuit Breaker), 3.3 (Tracing)
```

Nếu muốn thử thách:
```
Level 4 → 4.1 (Saga Orchestration), 4.5 (Admin Dashboard)
```

### Bước 2: Đọc tài liệu liên quan

Trước khi làm task, đọc:
```
README.md                      — tổng quan hệ thống
docs/system-architecture.md    — kiến trúc, component diagram
docs/kafka-saga-flow.md        — luồng Saga, Kafka topics
docs/cqrs-implementation-plan.md — CQRS chi tiết
```

### Bước 3: Làm task

1. Tạo branch: `git checkout -b task-1.1-order-history`
2. Implement theo acceptance criteria
3. Test thủ công qua Swagger/curl/React UI
4. (Optional) Viết unit test
5. Commit: `git commit -m "feat: add order history endpoint (Task 1.1)"`
6. (Optional) Tạo PR để review

### Bước 4: Verify

Mỗi task có **acceptance criteria** rõ ràng. Tự check xem có đáp ứng hết không.

Ví dụ Task 1.1:
```
✅ Endpoint trả list order theo customerId
✅ Sort mới nhất trước
✅ Swagger doc đầy đủ
✅ Response dùng ApiResponse<List<Order>>
```

### Bước 5: Document học được gì

Sau mỗi task, ghi lại:
```
- Pattern nào đã áp dụng?
- Vấn đề gì gặp phải?
- Giải pháp?
- Trade-off?
```

Có thể viết vào:
```
docs/learning-notes/task-1.1-order-history.md
```

---

## Câu hỏi gợi ý khi làm task

### Trước khi code

1. Pattern này giải quyết vấn đề gì?
2. Trade-off của pattern này?
3. File nào cần đọc trước khi sửa?
4. Có cần thêm dependency không?
5. Ảnh hưởng bao nhiêu service?

### Khi code

1. Code này có reuse được logic cũ không?
2. Naming có consistent với codebase không?
3. Có cần validation/error handling không?
4. Event này có cần idempotency không?
5. Log level nào phù hợp?

### Sau khi code

1. Acceptance criteria đã đủ chưa?
2. Test case gì cần cover?
3. Document cần update không?
4. Performance impact thế nào?
5. Nếu service này down, system có bị ảnh hưởng gì không?

---

## Gợi ý thứ tự học tối ưu

### Path 1: CQRS Deep Dive
```
1.3 (log projection) → 3.1 (backfill) → 2.2 (search ES) → 4.4 (Event Sourcing)
```

### Path 2: Resilience & Production-Ready
```
2.4 (health check) → 3.2 (circuit breaker) → 3.4 (rate limit) → 3.5 (outbox)
```

### Path 3: Saga Advanced
```
2.1 (cancel order) → 2.3 (scheduler alert) → 4.1 (Saga Orchestration + Payment)
```

### Path 4: Observability
```
1.3 (log) → 2.4 (health) → 3.3 (tracing) → metrics (tự research Prometheus)
```

### Path 5: Multi-Service Integration
```
2.5 (invoice PDF) → 4.5 (admin dashboard) → 4.1 (payment service)
```

---

## Tổng kết

Roadmap này có **25 task**, ước tính **100-150 giờ thực hành** nếu làm đầy đủ.

Không cần làm hết. Chọn task phù hợp với:
- Mục tiêu học (CQRS? Saga? Resilience?)
- Thời gian có (1-2h mỗi ngày? hay sprint 1 tuần?)
- Level hiện tại (mới học microservices? hay đã biết cơ bản?)

**Điều quan trọng nhất: làm xong mỗi task, hỏi bản thân "tại sao lại làm vậy?"**

Good luck! 🚀
