# DoGoo Order Management System

Hệ thống quản lý đơn hàng microservices hoàn chỉnh với **Spring Boot 3 + Spring Cloud + Kafka + Redis + Elasticsearch + Swagger UI + React UI**, áp dụng các pattern:

- **Microservices Architecture** — 9 services, database-per-service
- **Event-Driven (Choreography Saga)** — distributed transaction không dùng 2PC
- **API Gateway** — routing + JWT validation
- **Service Discovery** — Eureka
- **Eventual Consistency** — order COMPLETED khi inventory + invoice đều xong
- **Idempotent Consumer** — Kafka redeliver không gây side-effect
- **WebSocket** — realtime status push
- **Redis Cache** — product caching (Cache-Aside pattern)
- **Circuit Breaker** — Resilience4j (ready, chưa dùng trong demo này)

---

## Kiến trúc tổng quan

```
┌──────────┐
│  Client  │
└────┬─────┘
     │ HTTP
     ▼
┌─────────────────┐
│  API Gateway    │  :8080  JWT validate, routing
└────┬────────────┘
     │
┌────┼──────────────────────────────────────┐
│    ▼                                      │
│  Eureka Server  :8761  (Service Discovery)│
└───────────────────────────────────────────┘
     │
     ├─► Auth Service       :8081  (Login, JWT)
     ├─► Product Service    :8082  (CRUD + Redis cache)
     ├─► Order Service      :8083  (Saga coordinator + WebSocket)
     ├─► Inventory Service  :8084  (Consumer + idempotent)
     ├─► Invoice Service    :8085  (Consumer)
     └─► Notification Service :8086 (Consumer, side-effect only)

Infrastructure:
  ├─ PostgreSQL (5 databases: auth_db, product_db, order_db, inventory_db, invoice_db)
  ├─ Redis       :6379
  ├─ Kafka       :9092
  ├─ Elasticsearch :9200
  └─ Kafka UI    :8090
```

---

## Các module trong dự án

Dự án được tổ chức theo mô hình **multi-module Maven**. Mỗi module có một trách nhiệm riêng trong hệ thống microservices.

| Module | Port | Định nghĩa | Công dụng chính |
|---|---:|---|---|
| `common` | — | Thư viện dùng chung giữa các service. | Chứa các DTO/event chung như `ApiResponse`, `OrderCreatedEvent`, `InventoryDeductedEvent`, `InventoryDeductionFailedEvent`, `InvoiceGeneratedEvent`. Module này **không chạy độc lập**, chỉ được các service khác import để tránh lặp code. |
| `eureka-server` | `8761` | Service Discovery Server dùng Netflix Eureka. | Là nơi các service đăng ký địa chỉ của mình. Nhờ Eureka, Gateway có thể gọi service bằng tên logic như `lb://auth-service`, `lb://product-service` thay vì hardcode IP/port cụ thể. |
| `api-gateway` | `8080` | Cổng vào tập trung của toàn hệ thống, dùng Spring Cloud Gateway. | Nhận request từ client, route request đến service tương ứng, validate JWT cho API cần bảo vệ, inject `X-User-Id` xuống downstream service, cấu hình CORS cho React UI, và gom Swagger API docs của nhiều service vào một Swagger UI duy nhất. |
| `auth-service` | `8081` | Service phụ trách xác thực người dùng. | Cung cấp API register/login, kiểm tra username/password, phát hành JWT token. Client dùng token này để gọi các API protected thông qua Gateway. Service này sở hữu database `auth_db`. |
| `product-service` | `8082` | Service quản lý sản phẩm. | Cung cấp API tạo/list sản phẩm, lưu dữ liệu trong `product_db`, dùng Redis cache theo pattern Cache-Aside để tăng tốc đọc dữ liệu sản phẩm. |
| `order-service` | `8083` | Service quản lý đơn hàng và trạng thái Saga. | Nhận request tạo order, lưu order vào `order_db`, publish event `order.created` lên Kafka, consume event phản hồi từ Inventory/Invoice để cập nhật trạng thái order, và đẩy realtime order status qua WebSocket. |
| `inventory-service` | `8084` | Service quản lý tồn kho. | Consume event `order.created`, kiểm tra và trừ tồn kho, chống xử lý trùng bằng bảng `processed_orders`, dùng optimistic locking với `@Version`, publish `inventory.deducted` hoặc `inventory.failed`. Service này sở hữu `inventory_db`. |
| `invoice-service` | `8085` | Service tạo hóa đơn. | Consume event `order.created`, tạo invoice trong `invoice_db`, sau đó publish `invoice.generated` để Order Service biết bước hóa đơn đã hoàn tất. |
| `notification-service` | `8086` | Service xử lý thông báo/side-effect. | Consume event `order.created` và giả lập gửi email/log notification. Service này không quyết định thành công/thất bại của order Saga, nên nếu notification lỗi thì không làm order fail. |

### Luồng tương tác giữa các module

```text
React UI / Swagger / curl
        │
        ▼
API Gateway (:8080)
        │
        ├─► Auth Service (:8081)       register/login, cấp JWT
        ├─► Product Service (:8082)    quản lý sản phẩm
        ├─► Inventory Service (:8084)  seed/check stock qua REST
        └─► Order Service (:8083)      tạo/xem order
                    │
                    ▼
              Kafka: order.created
                    │
        ┌───────────┼───────────┐
        ▼           ▼           ▼
 Inventory      Invoice     Notification
 Service        Service     Service
        │           │
        ▼           ▼
inventory.*   invoice.generated
        │           │
        └─────► Order Service cập nhật trạng thái order
```

### Có cần start service theo thứ tự không?

**Có. Khi chạy local thủ công, nên start theo thứ tự** để tránh lỗi tạm thời như service chưa đăng ký Eureka, Gateway chưa tìm thấy service, hoặc Kafka/DB chưa sẵn sàng.

Thứ tự khuyến nghị:

```text
1. Infrastructure: docker compose up -d
2. eureka-server
3. auth-service
4. product-service
5. order-service
6. inventory-service
7. invoice-service
8. notification-service
9. api-gateway
10. dogoo-frontend
```

Giải thích:

- `common` không cần start vì đây chỉ là thư viện dùng chung.
- **Infrastructure phải chạy trước** vì các service phụ thuộc PostgreSQL, Redis, Kafka, Elasticsearch.
- **Eureka nên chạy trước các service backend** để service có nơi đăng ký discovery.
- Các backend service như `auth-service`, `product-service`, `order-service`, `inventory-service`, `invoice-service`, `notification-service` có thể start gần như song song sau Eureka.
- **API Gateway nên chạy sau Eureka và sau các service chính**. Nếu Gateway chạy trước, nó vẫn có thể start, nhưng khi gọi API có thể gặp `503 Service Unavailable` cho đến khi service đích đăng ký vào Eureka.
- **React frontend nên chạy cuối cùng** vì nó chỉ là client gọi API Gateway. Frontend có thể start trước, nhưng thao tác sẽ lỗi nếu Gateway/backend chưa sẵn sàng.
- Nếu consumer services như `inventory-service`, `invoice-service`, `notification-service` start sau khi order đã được tạo, Kafka vẫn có thể giữ message theo consumer group offset. Nhưng để demo realtime mượt, nên start đủ consumer trước khi tạo order.
- Trong production/Kubernetes, thứ tự start ít quan trọng hơn vì có readiness/liveness probes, retry, service discovery và autoscaling. Khi chạy local bằng terminal, start đúng thứ tự giúp dễ debug hơn.

---

## 🌐 React UI và Swagger API

Sau khi chạy hệ thống, mở trình duyệt:

| URL | Mô tả |
|---|---|
| [http://localhost:5173](http://localhost:5173) | **React UI** — Vite + React + Ant Design client, thao tác Auth/Product/Inventory/Order, realtime status qua WebSocket |
| [http://localhost:8080/swagger-ui.html](http://localhost:8080/swagger-ui.html) | **Swagger UI** — Aggregated API docs cho 4 services (Auth, Product, Order, Inventory) |
| [http://localhost:8090](http://localhost:8090) | Kafka UI |
| [http://localhost:8761](http://localhost:8761) | Eureka Dashboard |

### Swagger: Hướng dẫn sử dụng

1. Mở [http://localhost:8080/swagger-ui.html](http://localhost:8080/swagger-ui.html)
2. Chọn service cần test từ dropdown phía trên phải
3. Test `POST /register` trong **Auth Service** → copy token từ response
4. Click nút **Authorize 🔒** → điền `<token>` (không cần prefix `Bearer `)
5. Giờ đây các endpoint có 🔒 đều tự động gửi JWT

### React UI: Luồng end-to-end

```text
Register / Login → Create Product → Seed Stock → Create Order → Watch WebSocket/Polling → COMPLETED
```

Frontend được tách riêng theo mô hình client-server:

```bash
cd ..
cd dogoo-frontend
npm install
npm run dev
```

React dev server chạy ở [http://localhost:5173](http://localhost:5173) và gọi API Gateway ở `http://localhost:8080` qua Vite proxy/CORS.

---

## Luồng Kafka Event-Driven Saga

**Kịch bản: Client tạo đơn hàng → Saga xử lý distributed transaction**

```
[1] Client → POST /api/orders
              ↓
         Order Service
              ├─ Lưu order (status=PENDING) vào DB
              └─ Publish → topic: order.created
                              │
         ┌────────────────────┼────────────────────┐
         ▼                    ▼                    ▼
   Inventory Svc        Invoice Svc        Notification Svc
   consume              consume             consume
       │                    │                    │
   [2] Trừ tồn kho      [3] Tạo hóa đơn      [4] Gửi email (mock)
       ├─ Check             └─ Lưu invoice        └─ Log ra console
       │  processed_orders      vào DB               (không ảnh hưởng saga)
       │  (idempotency)     Publish →
       ├─ Deduct stock      topic: invoice.generated
       │  (@Version lock)        │
       └─ Mark processed         │
       Publish →                 │
       topic: inventory.deducted │
              │                  │
              └────────┬─────────┘
                       ▼
                Order Service consume
                ├─ inventoryDeducted = true
                ├─ invoiceGenerated = true
                └─ Check: CẢ HAI done → status = COMPLETED
                   Send WebSocket → Client nhận realtime

[5] Client GET /api/orders/{id} → thấy status = COMPLETED
```

**Key patterns trong luồng này:**

- **Choreography Saga**: không có coordinator trung tâm; mỗi service tự phản ứng với event và phát event tiếp.
- **Eventual Consistency**: order không "COMPLETED" ngay, mà sau khi nhiều service xử lý xong.
- **Idempotency**: Kafka có thể gửi lại event trùng (redelivery) → Inventory check `processed_orders` table.
- **Optimistic Locking**: Stock entity dùng `@Version` → nếu 2 đơn tranh chấp cùng SKU, 1 trong 2 retry.
- **Dead Letter Queue** (ready, chưa config): event fail nhiều lần → đẩy sang DLQ.
- **WebSocket push**: client không cần poll, nhận status update realtime.

---

## Cài đặt và chạy

### Yêu cầu

- **JDK 21**
- **Maven 3.8+**
- **Docker** + Docker Compose

### Bước 1: Chạy hạ tầng

```bash
cd dogoo-order-system
docker compose up -d
```

Kiểm tra:
- PostgreSQL: `psql -h localhost -U dogoo -d auth_db` (password: `dogoo123`)
- Redis: `redis-cli ping`
- Kafka: mở [http://localhost:8090](http://localhost:8090) (Kafka UI)
- Elasticsearch: `curl http://localhost:9200`

### Bước 2: Build toàn bộ project

```bash
mvn clean install -DskipTests
```

### Bước 3: Chạy từng service (mở 9 terminal)

**Terminal 1 — Eureka Server:**
```bash
cd eureka-server
mvn spring-boot:run
```
Mở [http://localhost:8761](http://localhost:8761) → thấy dashboard Eureka.

**Terminal 2 — API Gateway:**
```bash
cd api-gateway
mvn spring-boot:run
```

**Terminal 3 — Auth Service:**
```bash
cd auth-service
mvn spring-boot:run
```

**Terminal 4 — Product Service:**
```bash
cd product-service
mvn spring-boot:run
```

**Terminal 5 — Order Service:**
```bash
cd order-service
mvn spring-boot:run
```

**Terminal 6 — Inventory Service:**
```bash
cd inventory-service
mvn spring-boot:run
```

**Terminal 7 — Invoice Service:**
```bash
cd invoice-service
mvn spring-boot:run
```

**Terminal 8 — Notification Service:**
```bash
cd notification-service
mvn spring-boot:run
```

**Chờ tất cả đăng ký lên Eureka (check [http://localhost:8761](http://localhost:8761)).**

---

## Hướng dẫn test

### 1. Đăng ký user + lấy JWT

```bash
curl -X POST http://localhost:8080/api/auth/register \
  -H "Content-Type: application/json" \
  -d '{"username":"duy","password":"123456"}'
```

Response:
```json
{
  "success": true,
  "data": {
    "token": "eyJhbGciOiJIUzI1Ni...",
    "userId": 1,
    "username": "duy",
    "role": "USER"
  }
}
```

Lưu token vào biến:
```bash
TOKEN="eyJhbGciOiJIUzI1Ni..."
```

### 2. Tạo sản phẩm (qua Gateway, có JWT)

```bash
curl -X POST http://localhost:8080/api/products \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "sku": "LAPTOP-001",
    "name": "MacBook Pro M3",
    "category": "Electronics",
    "price": 2500
  }'
```

### 3. Thêm stock cho sản phẩm (direct call inventory, hoặc dùng SQL)

**Cách 1: Qua React UI** (khuyến nghị):
- Mở [http://localhost:5173](http://localhost:5173) → tab **Inventory**
- Nhập SKU `LAPTOP-001`, Quantity `100` → **Seed Stock**

**Cách 2: Qua REST API** (qua Gateway, có JWT):
```bash
curl -X POST http://localhost:8080/api/inventory/stock \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"sku": "LAPTOP-001", "quantity": 100}'
```

**Cách 3: SQL:**
```sql
-- Connect: psql -h localhost -U dogoo -d inventory_db
INSERT INTO stock (sku, quantity, version) VALUES ('LAPTOP-001', 100, 0);
```

Kiểm tra stock hiện tại:
```bash
curl http://localhost:8080/api/inventory/stock/LAPTOP-001 \
  -H "Authorization: Bearer $TOKEN"
```

### 4. Tạo đơn hàng → Saga bắt đầu

```bash
curl -X POST http://localhost:8080/api/orders \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "customerId": 1,
    "items": [
      {"productId": 1, "sku": "LAPTOP-001", "quantity": 2}
    ]
  }'
```

Response:
```json
{
  "success": true,
  "data": {
    "id": 1,
    "customerId": 1,
    "status": "PENDING",
    "totalAmount": 200,
    "items": [...]
  }
}
```

**Theo dõi log của từng service:**
- **Order Service**: publish `order.created`
- **Inventory Service**: consume → deduct stock → publish `inventory.deducted`
- **Invoice Service**: consume → tạo invoice → publish `invoice.generated`
- **Notification Service**: consume → log "Email sent (mocked)"
- **Order Service**: consume lại → check cả 2 done → `status = COMPLETED`

### 5. Kiểm tra status (poll REST)

```bash
curl http://localhost:8080/api/orders/1 \
  -H "Authorization: Bearer $TOKEN"
```

Sau vài giây, `status` sẽ chuyển từ `PENDING` → `PROCESSING` → `COMPLETED`.

### 6. Test WebSocket realtime (dùng `websocat` hoặc browser)

**Install websocat:**
```bash
# Windows: scoop install websocat
# Linux: cargo install websocat
```

**Connect:**
```bash
websocat ws://localhost:8083/ws/orders/1
```

Khi tạo đơn hàng mới (orderId=1), client WebSocket sẽ nhận:
```json
{"orderId": 1, "status": "PROCESSING"}
{"orderId": 1, "status": "COMPLETED"}
```

---

## Test Idempotency (Kafka redeliver)

**Giả lập:** Kafka gửi lại event `order.created` (ví dụ consumer crash trước commit offset).

1. Tạo đơn hàng → check stock đã trừ (ví dụ từ 100 → 98).
2. Gửi lại event thủ công (hoặc stop inventory service giữa chừng).
3. Inventory service check bảng `processed_orders` → thấy orderId đã xử lý → skip.
4. Stock vẫn là 98, không bị trừ lại.

**Code chính:** [InventoryService.java:27](inventory-service/src/main/java/com/dogoo/inventory/service/InventoryService.java#L27)

---

## Kafka Topics

| Topic | Producer | Consumer | Event |
|---|---|---|---|
| `order.created` | Order Service | Inventory, Invoice, Notification | OrderCreatedEvent |
| `inventory.deducted` | Inventory Service | Order Service | InventoryDeductedEvent |
| `inventory.failed` | Inventory Service | Order Service | InventoryDeductionFailedEvent |
| `invoice.generated` | Invoice Service | Order Service | InvoiceGeneratedEvent |

Mở **Kafka UI** [http://localhost:8090](http://localhost:8090) để xem message thực tế.

---

## Databases

| Service | Database | Port | Tables |
|---|---|---|---|
| auth-service | auth_db | 5432 | users |
| product-service | product_db | 5432 | products |
| order-service | order_db | 5432 | orders, order_items |
| inventory-service | inventory_db | 5432 | stock, processed_orders |
| invoice-service | invoice_db | 5432 | invoices |

Connect:
```bash
psql -h localhost -U dogoo -d order_db
# password: dogoo123
```

---

## Điểm học được từ project này

### 1. **Microservices patterns**
- Database-per-service
- API Gateway (routing + centralized JWT validation)
- Service Discovery (Eureka)
- Distributed config (có thể thêm Spring Cloud Config)

### 2. **Event-Driven Architecture**
- Pub/Sub với Kafka
- Choreography Saga (không dùng orchestrator)
- Eventual consistency
- Event key = orderId để giữ thứ tự trong partition

### 3. **Kafka deep dive**
- Producer config: JsonSerializer
- Consumer config: JsonDeserializer + trusted packages
- Group ID: nhiều consumer cùng group → mỗi message chỉ 1 consumer xử lý
- Idempotency: check processed table
- (Ready) DLQ: event fail nhiều lần

### 4. **WebSocket realtime**
- Push status từ server → client
- Map `orderId → WebSocketSession`

### 5. **Redis caching**
- Cache-Aside pattern
- `@Cacheable`, `@CacheEvict`
- TTL config

### 6. **Resilience patterns** (ready, chưa demo đầy đủ)
- Circuit Breaker (Resilience4j)
- Optimistic Locking (`@Version`)
- Retry (Kafka consumer tự retry)

### 7. **Security**
- JWT token (HMAC SHA-256)
- Gateway làm authentication trước khi forward
- Inject `X-User-Id` header vào downstream service

---

## Câu hỏi phỏng vấn có thể trả lời từ project này

**Q1: Giải thích luồng Saga trong hệ thống.**
> Order Service publish `order.created` → Inventory + Invoice consume song song → mỗi service xử lý xong publish event reply → Order Service consume lại, check cả 2 done → COMPLETED. Đây là **Choreography Saga**: không có coordinator trung tâm.

**Q2: Làm sao đảm bảo Kafka không trừ kho 2 lần khi redeliver?**
> Dùng bảng `processed_orders` lưu orderId đã xử lý. Consumer check trước khi deduct stock. Đây là **idempotency pattern**.

**Q3: Nếu 2 đơn hàng cùng mua 1 sản phẩm còn 1 cái, xử lý thế nào?**
> Entity `Stock` dùng `@Version` (optimistic locking). JPA tự throw `ObjectOptimisticLockingFailureException` nếu version mismatch → transaction rollback → Kafka consumer retry.

**Q4: Vì sao không dùng REST sync từ Order → Inventory?**
> REST sync tạo tight coupling: nếu Inventory down, Order API fail ngay. Kafka decouple: Order chỉ publish event, không đợi. Inventory xử lý khi sẵn sàng. Trade-off: **eventual consistency**.

**Q5: Database-per-service có nhược điểm gì?**
> Không JOIN trực tiếp giữa bảng của 2 service. Phải dùng API composition hoặc CQRS (materialized view). Transaction phân tán phức tạp hơn (dùng Saga).

**Q6: WebSocket khác gì với polling?**
> Polling: client gọi GET `/orders/1` liên tục → tốn bandwidth, delay. WebSocket: server push ngay khi có update → realtime, ít request hơn.

**Q7: Redis cache bị stale data khi nào?**
> Khi update product nhưng chưa evict cache. Giải pháp: `@CacheEvict` sau update/delete. Hoặc dùng TTL ngắn.

**Q8: Kafka topic nên chia theo gì?**
> Theo **event type** (order.created, inventory.deducted) hoặc theo **aggregate** (orders, products). Ở đây dùng event type để dễ subscribe.

---

## Mở rộng (production-ready)

Những thứ cần thêm khi đưa lên production:

1. **Outbox Pattern**: thay vì publish Kafka trực tiếp sau save DB, ghi vào bảng `outbox` trong cùng transaction → worker đọc outbox publish Kafka. Tránh mất event.

2. **Dead Letter Queue (DLQ)**: Kafka consumer fail nhiều lần → đẩy message sang DLQ topic để xử lý sau.

3. **Distributed Tracing**: Sleuth + Zipkin để trace request qua nhiều service.

4. **Centralized Logging**: ELK stack (Elasticsearch + Logstash + Kibana).

5. **API Rate Limiting**: Spring Cloud Gateway filter chặn request quá nhiều.

6. **Kubernetes**: deploy service vào K8s với Helm chart.

7. **CI/CD**: GitLab CI / GitHub Actions build + push Docker image + deploy.

8. **Monitoring**: Prometheus + Grafana theo dõi JVM metrics, Kafka lag.

9. **Secret Management**: Vault / AWS Secrets Manager thay vì hardcode password.

10. **OAuth2 Resource Server**: thay JWT tự ký bằng OAuth2 (Keycloak / Auth0).

---

## Troubleshooting

**Service không đăng ký lên Eureka:**
- Check Eureka chạy chưa: [http://localhost:8761](http://localhost:8761)
- Check application.yml có `eureka.client.service-url.defaultZone` đúng không

**Kafka consumer không nhận message:**
- Mở Kafka UI [http://localhost:8090](http://localhost:8090) → check topic có message không
- Check consumer group offset (có thể đã consume rồi nhưng không commit)
- Check `spring.json.trusted.packages` trong consumer config

**Order status mãi PENDING:**
- Check log Inventory Service + Invoice Service có consume không
- Check Kafka topic `order.created` có message không
- Check stock đã có dữ liệu chưa (bảng `stock` trong `inventory_db`)

**JWT không hợp lệ:**
- Check `jwt.secret` trong `api-gateway` và `auth-service` **phải giống nhau**
- Token hết hạn: mặc định 24h, check `jwt.expiration-ms`

---

## Tech Stack Summary

| Công nghệ | Version | Mục đích |
|---|---|---|
| **Java** | 21 | Core language |
| **Spring Boot** | 3.3.2 | Framework |
| **Spring Cloud** | 2023.0.3 | Microservices toolkit |
| **Spring Cloud Gateway** | — | API Gateway |
| **Eureka** | — | Service Discovery |
| **Kafka** | 7.6.0 (Confluent) | Event bus |
| **PostgreSQL** | 16 | Database |
| **Redis** | 7 | Cache |
| **Elasticsearch** | 8.13.4 | Search (ready, chưa dùng đầy đủ) |
| **Maven** | 3.8+ | Build tool |
| **Docker Compose** | — | Infrastructure |
| **Resilience4j** | — | Circuit Breaker (ready) |
| **JWT (jjwt)** | 0.12.5 | Authentication |
| **Lombok** | — | Boilerplate reduction |

---

## Liên hệ / Góp ý

Nếu gặp lỗi hoặc cần hỗ trợ, mở issue hoặc PR trên GitHub.

**Author:** Nguyen Dac Duy  
**Email:** dacduy2402@gmail.com  
**LinkedIn:** [linkedin.com/in/dacduy](https://linkedin.com/in/dacduy)

---

## License

MIT License — thoải mái dùng cho học tập và phỏng vấn.
