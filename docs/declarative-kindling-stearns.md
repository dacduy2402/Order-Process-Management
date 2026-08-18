# Plan: Áp dụng CQRS vào hệ thống DoGoo Order System

## Context

Người dùng yêu cầu **triển khai CQRS thật trong code** theo blueprint đã có tại `dogoo-order-system/docs/cqrs-implementation-plan.md`. Đây là bước sau khi đã có tài liệu thiết kế — giờ là hiện thực hóa code.

**Vấn đề hiện tại:** Hệ thống dùng **unified model** — cùng `OrderService`/`OrderRepository`/`Order` entity cho cả ghi (POST) và đọc (GET). Redis của Product chỉ là Cache-Aside. Kafka chỉ phục vụ Saga choreography, chưa sync read model.

**Quyết định đã xác nhận với người dùng (qua AskUserQuestion):**
1. **API style**: Giữ REST truyền thống bên ngoài — `POST /api/orders` → command side, `GET /api/orders/{id}` → query side. Controller route nội bộ.
2. **Order read model**: PostgreSQL read table `OrderReadSummary` + Elasticsearch `orders` index.
3. **Inventory read model**: Redis `stock:availability:{sku}` + Elasticsearch `inventory_stock` index.
4. **Product CQRS**: Triển khai luôn — Elasticsearch `products` index cho query/search.

**Ràng buộc quan trọng từ code hiện tại:**
- Kafka consumer config đang tắt type headers (`USE_TYPE_INFO_HEADERS=false`, `VALUE_DEFAULT_TYPE=Object`). Vì mỗi projection topic chứa nhiều event type → **bắt buộc dùng envelope** để deserialize an toàn.
- Hibernate `ddl-auto: update` — read table tự sinh từ entity, không cần migration tool.
- Inventory/Product pom **thiếu** Redis/Elasticsearch/Kafka dependency → phải thêm.
- Saga topics (`order.created`, `inventory.deducted`, `inventory.failed`, `invoice.generated`) **giữ nguyên**. Projection topics mới: `order.events`, `inventory.events`, `product.events`.

## Approach

Triển khai từng "vertical CQRS slice" cho 3 service (Order, Inventory, Product). Mỗi slice gồm:
- **Command side**: giữ write logic hiện tại, tách thành `*CommandService`.
- **Events**: publish projection event (dùng envelope) ra topic `*.events` sau khi write thành công.
- **Query side**: read model riêng (PostgreSQL/Redis/ES) + `*QueryService`.
- **Projection**: consumer topic `*.events`, upsert read model, có idempotency.

**Giảm rủi ro breakage:**
- Query service **fallback** về write repository khi read model chưa sẵn sàng (eventual consistency). Log warning khi fallback.
- **Backfill runner** (profile `backfill`) để seed read model ban đầu từ write DB.
- Không refactor package lớn trong pass đầu — thêm package `command`/`query`/`projection`/`readmodel` mới, giữ code cũ.

## Phases

### Phase 1: Foundation — common events + envelope + dependencies

**Common module** — thêm vào `common/src/main/java/com/dogoo/common/event/`:
- `ProjectionEventEnvelope` (record): `eventId`, `eventType`, `aggregateId`, `occurredAt`, `payload` (JsonNode) — dùng cho mọi projection topic để deserialize an toàn khi multi-type.
- `OrderStatusChangedEvent` (record): `eventId`, `orderId`, `status`, `reason`, `occurredAt`.
- `StockLevelChangedEvent` (record): `eventId`, `sku`, `newQuantity`, `changedAmount`, `orderId`, `occurredAt`.
- `ProductCreatedEvent`, `ProductUpdatedEvent`, `ProductDeletedEvent` (records).

**Dependencies** — thêm vào pom:
- `product-service/pom.xml`: `spring-kafka`, `spring-boot-starter-data-elasticsearch`.
- `inventory-service/pom.xml`: `spring-boot-starter-data-redis`, `spring-boot-starter-data-elasticsearch`.
- `order-service/pom.xml`: `spring-boot-starter-data-elasticsearch`.

**application.yml** — thêm config cho 3 service:
- `spring.elasticsearch.uris: http://localhost:9200` (order, inventory, product).
- `spring.data.redis` (inventory).
- `kafka.topics`: thêm `order-events`, `inventory-events`, `product-events`.

### Phase 2: Order CQRS

**Command side** (giữ write path):
- Tạo `order/.../command/OrderCommandService.java` — chuyển logic `createOrder` từ `OrderService` (sao chép, không xóa cũ ngay).
- `OrderController` POST → `OrderCommandService`.
- `OrderCommandService.createOrder`: publish `order.created` (Saga, giữ nguyên) + publish envelope `OrderCreatedEvent` vào `order.events` (projection).
- `OrderSagaService`: sau khi update status, publish `OrderStatusChangedEvent` vào `order.events` (không đụng Saga topics).

**Query side**:
- `order/.../readmodel/OrderReadSummary.java` — `@Entity` `order_read_summary` (PostgreSQL), có `lastEventId`, `lastProjectedAt`.
- `order/.../readmodel/OrderReadSummaryRepository.java`.
- `order/.../readmodel/OrderReadDocument.java` — `@Document(indexName="orders")` (ES).
- `order/.../readmodel/OrderSearchRepository.java` — `ElasticsearchRepository`.
- `order/.../query/OrderQueryService.java` — `getOrderById` (ưu tiên `OrderReadSummary`, fallback `OrderRepository` + log).
- `OrderController` GET → `OrderQueryService`.

**Projection**:
- `order/.../projection/OrderProjectionEventProducer.java` — publish envelope lên `order.events`.
- `order/.../projection/OrderProjectionConsumer.java` — `@KafkaListener` topic `order.events`, groupId `order-read-projection`. Deserialize `ProjectionEventEnvelope`, switch `eventType`, gọi handler.
- `order/.../projection/OrderProjectionHandler.java` — upsert `OrderReadSummary` + `OrderReadDocument`, check `lastEventId` idempotency.

### Phase 3: Inventory CQRS

**Command side** (giữ write path):
- `inventory/.../command/InventoryCommandService.java` — chuyển logic `deductStock` từ `InventoryService`. Giữ nguyên `processed_orders` idempotency + `@Version` optimistic locking.
- Sau mỗi SKU trừ thành công: publish `StockLevelChangedEvent` vào `inventory.events`.

**Query side**:
- `inventory/.../readmodel/StockAvailabilityCache.java` — record cho Redis value (`sku`, `quantity`, `lastUpdated`, `lastEventId`).
- `inventory/.../readmodel/StockRedisRepository.java` — `RedisTemplate<String, Object>` với JSON serializer.
- `inventory/.../readmodel/StockReadDocument.java` — `@Document(indexName="inventory_stock")`.
- `inventory/.../readmodel/StockSearchRepository.java`.
- `inventory/.../query/InventoryQueryService.java` — `getStock(sku)` (Redis → fallback `StockRepository` PostgreSQL).
- `StockController` GET stock → `InventoryQueryService`.

**Projection**:
- `inventory/.../projection/InventoryProjectionConsumer.java` — topic `inventory.events`, groupId `inventory-read-projection`.
- `inventory/.../projection/InventoryProjectionHandler.java` — update Redis + ES, check `lastEventId`.

### Phase 4: Product CQRS

**Command side**:
- `product/.../command/ProductCommandService.java` — chuyển create/update/delete từ `ProductService`. Giữ Redis cache-aside hiện tại.
- Sau create/update/delete: publish `ProductCreated/Updated/DeletedEvent` vào `product.events`.
- Cần thêm Kafka config (producer + `KafkaConsumerConfig` style copy từ order-service).

**Query side**:
- `product/.../readmodel/ProductReadDocument.java` — `@Document(indexName="products")`.
- `product/.../readmodel/ProductSearchRepository.java`.
- `product/.../query/ProductQueryService.java` — `getById`/`search` (ES → fallback `ProductRepository` + log).
- `ProductController` GET → `ProductQueryService`, POST/PUT/DELETE → `ProductCommandService`.

**Projection**:
- `product/.../projection/ProductProjectionConsumer.java` + handler — upsert/delete `ProductReadDocument`.

### Phase 5: Backfill

Tạo runner chạy theo profile `backfill` cho mỗi service (Order, Inventory, Product):
- Đọc tất cả record từ write repository.
- Project vào read model (PostgreSQL read table, Redis, ES).
- Không auto-run ở startup.

Ví dụ: `OrderProjectionBackfill` implements `ApplicationRunner`, active chỉ khi profile `backfill`.

## Critical Files

**Sửa:**
- `order-service/.../controller/OrderController.java` — route POST→command, GET→query.
- `order-service/.../service/OrderSagaService.java` — publish `OrderStatusChangedEvent`.
- `order-service/src/main/resources/application.yml` — thêm ES config + topic `order-events`.
- `inventory-service/.../service/InventoryService.java` — publish `StockLevelChangedEvent`.
- `inventory-service/.../controller/StockController.java` — GET stock→query.
- `inventory-service/src/main/resources/application.yml` — thêm Redis + ES config + topic `inventory-events`.
- `inventory-service/pom.xml` — thêm Redis + ES dependency.
- `product-service/.../controller/ProductController.java` — route GET→query, POST/PUT/DELETE→command.
- `product-service/src/main/resources/application.yml` — thêm ES config + Kafka + topic `product-events`.
- `product-service/pom.xml` — thêm Kafka + ES dependency.
- 3 file pom đã nêu ở Phase 1.

**Tạo mới (mỗi service):**
- `command/*CommandService.java`
- `query/*QueryService.java`
- `readmodel/*ReadSummary.java`/`*ReadDocument.java`, repository
- `projection/*ProjectionConsumer.java`, handler, event producer
- `backfill/*Backfill.java`

**Common:**
- `common/.../event/ProjectionEventEnvelope.java`
- `common/.../event/OrderStatusChangedEvent.java`
- `common/.../event/StockLevelChangedEvent.java`
- `common/.../event/ProductCreatedEvent.java`, `ProductUpdatedEvent.java`, `ProductDeletedEvent.java`

## Reuse existing

- `OrderEventProducer` (pattern KafkaTemplate + CompletableFuture) → áp dụng cho projection producers.
- `KafkaConsumerConfig` (order-service) → copy sang product-service (inventory đã có qua yaml).
- `ApiResponse` wrapper cho tất cả controller response.
- `CacheConfig` (product-service) → tham khảo cho Redis config inventory-service.
- Naming/Lombok convention: `@Data` entity, `record` DTO/event, `@RequiredArgsConstructor` service.

## Risks & Mitigation

1. **Eventual consistency (GET miss sau POST)** → Query service fallback write repository, backfill trước switch.
2. **Kafka deserialize multi-type topic** → dùng `ProjectionEventEnvelope` (payload là JsonNode), không phụ thuộc type headers.
3. **Projection out-of-order** → check `lastEventId`/`occurredAt` trong handler.
4. **DB write + Kafka publish không atomic** → publish sau commit (trong cùng method, accept eventual); follow-up: Outbox pattern (ngoài scope).
5. **ES/Redis unavailable** → command path không phụ thuộc ES/Redis; GET có fallback DB.
6. **Backfill overwrite data mới** → chạy profile thủ công, không auto-run startup.

## Verification

**Build:**
```
mvn -pl common clean install
mvn clean test
```

**Manual end-to-end (sau docker compose up -d):**
```
POST /api/orders → kiểm tra order.created (Saga) + order.events (projection)
GET /api/orders/{id} → đọc từ OrderReadSummary (hoặc fallback)
GET http://localhost:9200/orders/_search → document có trong ES
GET /api/stock/{sku} → Redis → fallback PostgreSQL
GET http://localhost:9200/inventory_stock/_search
POST/PUT/DELETE /api/products → product.events
GET http://localhost:9200/products/_search
```

**Kafka UI** (http://localhost:8090): verify 3 topic mới có message, consumer group `*-read-projection` có offset tăng.

**Unit test trọng yếu:**
- Command: verify write DB + publish Saga + publish projection event.
- Query: read model hit + fallback.
- Projection: idempotency (cùng eventId skip), upsert đúng read model.

## Notes

- Pass đầu tiên **giữ fallback** để giảm breakage. Follow-up: bỏ fallback khi projection ổn định.
- Không refactor package lớn cùng lúc với behavior change — thêm package mới, code cũ giữ làm fallback path.
- Scope **không** bao gồm: Outbox pattern, DLQ/retry chuyên biệt, Flyway/Liquibase, full search endpoints nâng cao, observability/metrics.
