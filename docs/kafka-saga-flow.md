# Kafka & Saga Pattern trong DoGoo Order System

> File này mô tả cơ chế Kafka xử lý bất đồng bộ và Choreography Saga trong dự án.  
> Lấy ví dụ thực tế với action **tạo đơn hàng** (Create Order).

---

## Mục lục

1. [Kafka là gì và tại sao dùng ở đây?](#1-kafka-là-gì-và-tại-sao-dùng-ở-đây)
2. [Các Kafka topic trong dự án](#2-các-kafka-topic-trong-dự-án)
3. [Flow tạo order — toàn cảnh](#3-flow-tạo-order--toàn-cảnh)
4. [Bước 1 — Order Service tạo order và publish event](#4-bước-1--order-service-tạo-order-và-publish-event)
5. [Bước 2 — Kafka nhận và phân phối event](#5-bước-2--kafka-nhận-và-phân-phối-event)
6. [Bước 3 — Inventory Service trừ kho](#6-bước-3--inventory-service-trừ-kho)
7. [Bước 4 — Invoice Service tạo hóa đơn](#7-bước-4--invoice-service-tạo-hóa-đơn)
8. [Bước 5 — Notification Service gửi thông báo](#8-bước-5--notification-service-gửi-thông-báo)
9. [Bước 6 — Order Service cập nhật trạng thái cuối](#9-bước-6--order-service-cập-nhật-trạng-thái-cuối)
10. [Trường hợp thất bại — không đủ tồn kho](#10-trường-hợp-thất-bại--không-đủ-tồn-kho)
11. [Vì sao không dùng REST đồng bộ?](#11-vì-sao-không-dùng-rest-đồng-bộ)
12. [Choreography Saga là gì?](#12-choreography-saga-là-gì)
13. [Idempotency — chống xử lý trùng](#13-idempotency--chống-xử-lý-trùng)
14. [Consumer Group trong dự án](#14-consumer-group-trong-dự-án)
15. [Tóm tắt toàn bộ flow](#15-tóm-tắt-toàn-bộ-flow)

---

## 1. Kafka là gì và tại sao dùng ở đây?

**Apache Kafka** là một message broker phân tán.

Vai trò đơn giản: là "kênh truyền tin" giữa các service.

```text
Service A  ──publish──►  Kafka topic  ──consume──►  Service B
```

Service A gọi là **Producer** — nó gửi message.  
Service B gọi là **Consumer** — nó đọc message và xử lý.  
**Topic** là tên của kênh truyền, ví dụ `order.created`.

### Tại sao dùng Kafka thay vì REST?

Khi tạo order, hệ thống cần:

- Trừ tồn kho
- Tạo hóa đơn
- Gửi notification

Nếu dùng REST đồng bộ:

```text
order-service gọi inventory-service  ──chờ──► phản hồi
order-service gọi invoice-service    ──chờ──► phản hồi
order-service gọi notification-service ──chờ──► phản hồi
```

Vấn đề:
- Nếu một service down → toàn bộ flow tạo order lỗi.
- Các bước xử lý phải chờ nhau → chậm.
- `order-service` phụ thuộc mạnh vào nhiều service khác.

Với Kafka:

```text
order-service publish event ──► Kafka
                                  │
                    ┌─────────────┼─────────────┐
                    ▼             ▼             ▼
            inventory       invoice      notification
            (trừ kho)    (tạo hóa đơn)  (gửi thông báo)
```

- Các bước xử lý song song, không chờ nhau.
- `order-service` không cần biết địa chỉ hay API của service khác.
- Nếu một consumer tạm thời down, Kafka giữ message, consumer tự xử lý lại sau.

---

## 2. Các Kafka topic trong dự án

| Topic | Producer | Consumer(s) | Ý nghĩa |
|---|---|---|---|
| `order.created` | `order-service` | `inventory-service`, `invoice-service`, `notification-service` | Đơn hàng mới được tạo |
| `inventory.deducted` | `inventory-service` | `order-service` | Trừ kho thành công |
| `inventory.failed` | `inventory-service` | `order-service` | Trừ kho thất bại (không đủ hàng) |
| `invoice.generated` | `invoice-service` | `order-service` | Hóa đơn đã được tạo |

---

## 3. Flow tạo order — toàn cảnh

```text
Client (React UI / Swagger)
        │
        │  POST /api/orders
        ▼
API Gateway (:8080)
        │  validate JWT, inject X-User-Id
        ▼
Order Service (:8083)
        │
        ├─ [1] Lưu order vào order_db
        │      status = CREATED
        │
        └─ [2] Publish ──► Kafka: order.created
                                    │
                    ┌───────────────┼───────────────┐
                    ▼               ▼               ▼
            inventory-service  invoice-service  notification-service
            [3] Trừ kho        [4] Tạo hóa đơn  [5] Gửi thông báo
                    │               │
                    ▼               ▼
            inventory.*       invoice.generated
                    │               │
                    └───────┬───────┘
                            ▼
                    Order Service
                    [6] Cập nhật order status
                        → COMPLETED hoặc FAILED
                            │
                            ▼
                    WebSocket push → Client
```

---

## 4. Bước 1 — Order Service tạo order và publish event

Client gửi request:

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

`order-service` xử lý:

1. Validate JWT (đã được Gateway làm trước, inject `X-User-Id`).
2. Tạo bản ghi order trong database `order_db`.
3. Gán trạng thái ban đầu: `CREATED`.
4. Publish event `order.created` lên Kafka.
5. **Trả response về client ngay**, không chờ các bước phía sau.

Event được publish lên Kafka:

```json
{
  "orderId": 1001,
  "customerId": "1",
  "items": [
    { "productId": 1, "sku": "LAPTOP-001", "quantity": 1 }
  ]
}
```

> Client nhận response ngay khi order được lưu và event được publish.  
> Các bước trừ kho, tạo hóa đơn, notification diễn ra bất đồng bộ ở phía sau.

---

## 5. Bước 2 — Kafka nhận và phân phối event

Kafka nhận event `order.created` và lưu vào topic.

Ba service subscribe topic `order.created`:

```text
Kafka: order.created
        │
        ├─► inventory-service (consumer group: inventory-group)
        ├─► invoice-service   (consumer group: invoice-group)
        └─► notification-service (consumer group: notification-group)
```

Mỗi service có **consumer group riêng**, nên mỗi service đều nhận được bản copy của event đó.

---

## 6. Bước 3 — Inventory Service trừ kho

`inventory-service` consume event `order.created`.

Logic xử lý:

```text
1. Đọc orderId từ event
2. Kiểm tra bảng processed_orders
   → Nếu đã xử lý orderId này rồi: bỏ qua (idempotency)
3. Kiểm tra tồn kho theo sku
4. Nếu đủ hàng:
   - Trừ tồn kho (dùng @Version để optimistic locking)
   - Ghi orderId vào bảng processed_orders
   - Publish event inventory.deducted
5. Nếu không đủ hàng:
   - Publish event inventory.failed
```

### Thành công:

```json
// inventory.deducted
{
  "orderId": 1001,
  "success": true
}
```

### Thất bại:

```json
// inventory.failed
{
  "orderId": 1001,
  "reason": "Not enough stock for SKU LAPTOP-001"
}
```

### Optimistic Locking (`@Version`)

Khi nhiều order cùng trừ kho một sản phẩm đồng thời:

```text
Thread A đọc: stock = 5, version = 3
Thread B đọc: stock = 5, version = 3

Thread A UPDATE stock = 4, version = 4  ← thành công
Thread B UPDATE stock = 4, WHERE version = 3 ← thất bại vì version đã là 4
Thread B retry lại
```

Nhờ `@Version`, hệ thống không cần lock cứng database mà vẫn tránh race condition.

---

## 7. Bước 4 — Invoice Service tạo hóa đơn

Cùng lúc Inventory đang xử lý, `invoice-service` cũng consume `order.created` và chạy song song.

Logic:

```text
1. Tạo invoice trong invoice_db
2. Gán invoiceId, tổng tiền, thông tin order
3. Publish event invoice.generated
```

```json
// invoice.generated
{
  "orderId": 1001,
  "invoiceId": 5001,
  "status": "GENERATED"
}
```

---

## 8. Bước 5 — Notification Service gửi thông báo

`notification-service` consume `order.created`, giả lập gửi email/log.

Đặc điểm quan trọng: **service này là side-effect only**.

Nghĩa là:
- Nó không publish event phản hồi nào.
- `order-service` không chờ kết quả từ nó.
- Nếu notification lỗi, order vẫn tiếp tục xử lý bình thường.

---

## 9. Bước 6 — Order Service cập nhật trạng thái cuối

`order-service` consume hai topic phản hồi:

```text
inventory.deducted   hoặc   inventory.failed
invoice.generated
```

Logic cập nhật trạng thái:

```text
Nhận inventory.deducted → đánh dấu inventory = OK
Nhận invoice.generated  → đánh dấu invoice = OK

Nếu cả inventory OK và invoice OK:
    → Update order status = COMPLETED

Nếu nhận inventory.failed:
    → Update order status = FAILED
```

Sau khi cập nhật, `order-service` đẩy trạng thái mới qua **WebSocket**:

```text
ws://localhost:8083/ws/orders/{orderId}
```

React UI subscribe WebSocket này để hiển thị realtime status update.

---

## 10. Trường hợp thất bại — không đủ tồn kho

```text
Client tạo order: LAPTOP-001, quantity = 10
inventory-service kiểm tra kho: chỉ còn 3

inventory-service publish: inventory.failed
        │
        ▼
order-service consume inventory.failed
        │
        ▼
Update order status = FAILED
        │
        ▼
WebSocket push status FAILED → Client
```

---

## 11. Vì sao không dùng REST đồng bộ?

| Tiêu chí | REST đồng bộ | Kafka bất đồng bộ |
|---|---|---|
| Tốc độ trả response | Chậm (chờ hết các bước) | Nhanh (trả response ngay sau khi lưu order) |
| Coupling giữa service | Cao (order-service cần biết URL từng service) | Thấp (chỉ biết topic name) |
| Khả năng chịu lỗi | Một service down → cả flow lỗi | Service down → Kafka giữ message, xử lý lại sau |
| Xử lý song song | Phải thực hiện tuần tự | Tự nhiên song song |
| Mở rộng consumer | Phải sửa order-service | Thêm service mới subscribe topic, không cần sửa producer |

---

## 12. Choreography Saga là gì?

Saga Pattern giải quyết bài toán: **làm sao đảm bảo tính nhất quán dữ liệu khi một transaction trải rộng trên nhiều service?**

Có hai kiểu Saga:

### Orchestration Saga (có người chỉ huy)

```text
Saga Orchestrator
  │
  ├─► gọi inventory-service
  ├─► gọi invoice-service
  └─► gọi notification-service
```

Có một service trung tâm ra lệnh từng bước.  
Nếu bước nào fail, Orchestrator chỉ đạo rollback.

### Choreography Saga (tự phối hợp — dự án đang dùng)

```text
Không có người chỉ huy.
Mỗi service tự nghe event và tự publish event kết quả.
```

Flow:

```text
order-service    publish ──► order.created
inventory-service consume order.created, publish ──► inventory.deducted / inventory.failed
invoice-service   consume order.created, publish ──► invoice.generated
order-service    consume inventory.* + invoice.generated → cập nhật trạng thái cuối
```

Mỗi service chỉ cần biết:
- Mình cần nghe topic nào.
- Sau khi xử lý xong, mình publish event nào.

**Ưu điểm Choreography:**
- Không có single point of failure (orchestrator).
- Các service thực sự độc lập.
- Dễ thêm service mới vào flow.

**Nhược điểm Choreography:**
- Khó visualize toàn bộ flow (không có một chỗ nào nhìn thấy hết).
- Khi cần debug, phải trace qua nhiều service và topic.

---

## 13. Idempotency — chống xử lý trùng

Kafka đảm bảo **at-least-once delivery**: message có thể được deliver nhiều hơn 1 lần trong một số tình huống.

Ví dụ:

```text
inventory-service nhận message order.created
→ Trừ kho xong
→ Chuẩn bị commit offset
→ Mất kết nối với Kafka broker
→ Kafka không nhận được commit
→ Kafka re-deliver message lần nữa
→ inventory-service nhận lại cùng orderId
```

Nếu không có cơ chế chống trùng, tồn kho sẽ bị trừ hai lần.

### Cách dự án xử lý — bảng `processed_orders`

```sql
CREATE TABLE processed_orders (
    order_id BIGINT PRIMARY KEY
);
```

Logic:

```text
Consumer nhận message orderId = 1001
→ SELECT FROM processed_orders WHERE order_id = 1001
→ Nếu có: bỏ qua, đã xử lý rồi
→ Nếu chưa có:
    - Trừ kho
    - INSERT INTO processed_orders (order_id) VALUES (1001)
    - Publish inventory.deducted
```

Nhờ đó, dù message đến bao nhiêu lần, tồn kho chỉ bị trừ một lần.

---

## 14. Consumer Group trong dự án

Mỗi service có một **consumer group** riêng.

Consumer group là cách Kafka biết "ai đã đọc message đến đâu".

```text
Topic: order.created
        │
        ├─► consumer group: inventory-group  → inventory-service
        ├─► consumer group: invoice-group    → invoice-service
        └─► consumer group: notification-group → notification-service
```

Vì mỗi group riêng biệt, khi một message được publish lên `order.created`, **cả ba service đều nhận được message đó**, không phải chỉ một.

Nếu ba service dùng cùng một consumer group, Kafka sẽ chỉ deliver message cho một trong ba, không phải tất cả.

---

## 15. Tóm tắt toàn bộ flow

```text
[Client]
  POST /api/orders

[API Gateway]
  Validate JWT → inject X-User-Id → route đến order-service

[Order Service]
  1. Lưu order vào DB: status = CREATED
  2. Publish: order.created

[Kafka: order.created]
  → inventory-service
  → invoice-service
  → notification-service

[inventory-service]
  3. Kiểm tra orderId trong processed_orders
  4. Kiểm tra tồn kho
  5a. Đủ hàng → trừ kho → publish inventory.deducted
  5b. Không đủ → publish inventory.failed

[invoice-service]
  3. Tạo invoice trong DB
  4. Publish invoice.generated

[notification-service]
  3. Gửi email/log (side-effect, không ảnh hưởng order)

[Order Service consume phản hồi]
  Nhận inventory.deducted + invoice.generated → COMPLETED
  Nhận inventory.failed                       → FAILED

[WebSocket push → Client]
  Client nhận realtime status update
```

---

> Tiếp theo có thể khai thác thêm:
> - Cấu hình Kafka producer/consumer trong Spring Boot
> - Cách đọc và debug message trên Kafka UI (`http://localhost:8090`)
> - Retry và Dead Letter Queue khi consumer lỗi
> - So sánh Choreography vs Orchestration Saga chi tiết hơn
> - Cách WebSocket hoạt động song song với Kafka flow
