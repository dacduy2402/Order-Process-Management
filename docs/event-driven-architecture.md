# Event-Driven Architecture trong DoGoo Order System

> File này giải thích **Event-Driven Architecture (EDA)** là gì, các khái niệm liên quan, hệ thống DoGoo đang áp dụng EDA như thế nào, và sơ đồ mô tả hoạt động **phát, truyền, nhận message Kafka** trong kiến trúc hiện tại.

---

## Mục lục

1. [Event-Driven Architecture là gì?](#1-event-driven-architecture-là-gì)
2. [Nhiệm vụ của Event-Driven Architecture](#2-nhiệm-vụ-của-event-driven-architecture)
3. [Các khái niệm chính trong EDA](#3-các-khái-niệm-chính-trong-eda)
4. [Hệ thống này có sử dụng EDA không?](#4-hệ-thống-này-có-sử-dụng-eda-không)
5. [Các nhóm event trong hệ thống](#5-các-nhóm-event-trong-hệ-thống)
6. [Sơ đồ tổng quan phát, truyền và nhận Kafka message](#6-sơ-đồ-tổng-quan-phát-truyền-và-nhận-kafka-message)
7. [Flow Kafka Saga khi tạo Order](#7-flow-kafka-saga-khi-tạo-order)
8. [Flow Kafka Projection cho CQRS](#8-flow-kafka-projection-cho-cqrs)
9. [Cách Kafka truyền message trong hệ thống](#9-cách-kafka-truyền-message-trong-hệ-thống)
10. [Consumer Group và vì sao mỗi service đều nhận được message](#10-consumer-group-và-vì-sao-mỗi-service-đều-nhận-được-message)
11. [Idempotency và at-least-once delivery](#11-idempotency-và-at-least-once-delivery)
12. [EDA khác gì với DDD Architecture?](#12-eda-khác-gì-với-ddd-architecture)
13. [EDA, DDD, CQRS và Saga liên hệ với nhau như thế nào?](#13-eda-ddd-cqrs-và-saga-liên-hệ-với-nhau-như-thế-nào)
14. [Đánh giá mức áp dụng EDA trong hệ thống](#14-đánh-giá-mức-áp-dụng-eda-trong-hệ-thống)
15. [Hướng bổ sung để EDA đầy đủ hơn](#15-hướng-bổ-sung-để-eda-đầy-đủ-hơn)
16. [Outbox Pattern](#16-outbox-pattern)
17. [Dead Letter Queue](#17-dead-letter-queue)
18. [Retry Policy chuyên biệt](#18-retry-policy-chuyên-biệt)
19. [Schema Registry](#19-schema-registry)
20. [Distributed Tracing](#20-distributed-tracing)
21. [Monitoring và Alerting cho Consumer Lag](#21-monitoring-và-alerting-cho-consumer-lag)
22. [Kết luận](#22-kết-luận)

---

## 1. Event-Driven Architecture là gì?

**Event-Driven Architecture**, viết tắt là **EDA**, là kiến trúc trong đó các thành phần trong hệ thống giao tiếp với nhau thông qua **event**.

Thay vì service A gọi trực tiếp service B bằng REST đồng bộ:

```text
Order Service ──REST──► Inventory Service
```

service A phát ra một event vào message broker:

```text
Order Service ──publish event──► Kafka
```

service B, C, D nếu quan tâm thì tự subscribe event đó:

```text
Kafka
 ├─► Inventory Service
 ├─► Invoice Service
 └─► Notification Service
```

Nói ngắn gọn:

```text
Event-Driven Architecture = hệ thống phản ứng với các sự kiện đã xảy ra.
```

---

## 2. Nhiệm vụ của Event-Driven Architecture

### 2.1 Giảm coupling giữa các service

Nếu dùng REST đồng bộ, `order-service` phải biết API/URL của các service khác:

```text
order-service gọi inventory-service
order-service gọi invoice-service
order-service gọi notification-service
```

Với EDA, `order-service` chỉ cần publish event:

```text
OrderCreatedEvent → Kafka topic: order.created
```

Các service khác tự consume nếu cần.

### 2.2 Xử lý bất đồng bộ

Sau khi tạo order:

```text
Order Service lưu DB
Order Service publish event
Order Service trả response
```

Các bước trừ kho, tạo hóa đơn, gửi notification chạy phía sau.

Client không cần chờ toàn bộ flow hoàn tất.

### 2.3 Dễ mở rộng thêm consumer mới

Nếu sau này thêm `analytics-service`, không cần sửa `order-service`.

Chỉ cần:

```text
analytics-service subscribe topic order.created
```

### 2.4 Tăng khả năng chịu lỗi

Nếu `notification-service` tạm thời down:

```text
Order vẫn tạo được
Kafka vẫn giữ message
Notification service online lại thì consume tiếp
```

### 2.5 Hỗ trợ Saga và CQRS

Trong hệ thống này, EDA là nền tảng cho:

```text
Saga Pattern       → điều phối tạo order qua nhiều service
CQRS Projection    → đồng bộ read model từ write model
Eventual consistency
Async processing
```

---

## 3. Các khái niệm chính trong EDA

### 3.1 Event

**Event** là thông điệp mô tả một việc **đã xảy ra**.

Ví dụ:

```text
OrderCreatedEvent
InventoryDeductedEvent
InventoryDeductionFailedEvent
InvoiceGeneratedEvent
ProductUpdatedEvent
StockLevelChangedEvent
```

Event thường dùng thì quá khứ:

```text
OrderCreated      = Order đã được tạo
InventoryDeducted = Kho đã được trừ
InvoiceGenerated  = Hóa đơn đã được tạo
```

Không nên nhầm với command:

```text
Command: CreateOrder, DeductStock, GenerateInvoice
Event:   OrderCreated, StockDeducted, InvoiceGenerated
```

### 3.2 Producer

**Producer** là service phát message vào Kafka.

Trong hệ thống:

| Producer | Topic phát ra | Mục đích |
|---|---|---|
| `order-service` | `order.created` | Bắt đầu Saga tạo order |
| `order-service` | `order.events` | Đồng bộ Order read model |
| `inventory-service` | `inventory.deducted` | Báo trừ kho thành công |
| `inventory-service` | `inventory.failed` | Báo trừ kho thất bại |
| `inventory-service` | `inventory.events` | Đồng bộ Inventory read model |
| `invoice-service` | `invoice.generated` | Báo tạo hóa đơn xong |
| `product-service` | `product.events` | Đồng bộ Product read model |

Trong Spring Boot, producer thường dùng:

```java
kafkaTemplate.send(topic, key, event);
```

### 3.3 Consumer

**Consumer** là service nhận message từ Kafka và xử lý.

Trong hệ thống:

| Consumer | Topic nghe | Việc xử lý |
|---|---|---|
| `inventory-service` | `order.created` | Trừ kho |
| `invoice-service` | `order.created` | Tạo invoice |
| `notification-service` | `order.created` | Gửi notification/log |
| `order-service` | `inventory.deducted` | Đánh dấu inventory OK |
| `order-service` | `inventory.failed` | Đánh dấu order FAILED |
| `order-service` | `invoice.generated` | Đánh dấu invoice OK |
| `order-service` | `order.events` | Cập nhật Order read model |
| `inventory-service` | `inventory.events` | Cập nhật Redis + Elasticsearch |
| `product-service` | `product.events` | Cập nhật Elasticsearch |

Trong Spring Boot, consumer thường dùng:

```java
@KafkaListener(topics = "${kafka.topics.order-created}", groupId = "inventory-group")
public void consume(OrderCreatedEvent event) {
    ...
}
```

### 3.4 Message Broker / Event Broker

**Message Broker** là hạ tầng trung gian nhận event từ producer và phân phối đến consumer.

Trong hệ thống này:

```text
Message Broker = Apache Kafka
```

Flow cơ bản:

```text
Producer ──► Kafka topic ──► Consumer
```

### 3.5 Topic

**Topic** là kênh chứa message.

Ví dụ:

```text
order.created
inventory.deducted
inventory.failed
invoice.generated
order.events
inventory.events
product.events
```

Topic giúp phân loại event theo mục đích.

### 3.6 Event Payload

**Payload** là dữ liệu bên trong event.

Ví dụ `OrderCreatedEvent`:

```json
{
  "orderId": 1001,
  "customerId": "1",
  "items": [
    {
      "productId": 1,
      "sku": "LAPTOP-001",
      "quantity": 1
    }
  ]
}
```

### 3.7 Event Key

Kafka message có thể có **key**.

Ví dụ:

```text
key = orderId
key = sku
key = productId
```

Key giúp các message cùng key đi vào cùng partition, từ đó giữ thứ tự tương đối cho cùng một aggregate.

Ví dụ:

```text
OrderCreatedEvent(orderId=1001)
OrderStatusChangedEvent(orderId=1001)
```

nên dùng cùng key `1001`.

### 3.8 Consumer Group

**Consumer Group** cho Kafka biết consumer nào đã đọc message đến đâu.

Ví dụ topic `order.created`:

```text
order.created
 ├─ consumer group: inventory-group     → inventory-service
 ├─ consumer group: invoice-group       → invoice-service
 └─ consumer group: notification-group  → notification-service
```

Vì mỗi group khác nhau, cả ba service đều nhận được cùng một message.

### 3.9 Projection

**Projection** là quá trình consume event để cập nhật read model.

Trong hệ thống:

```text
OrderCreatedEvent / OrderStatusChangedEvent
  │
  ▼
OrderProjectionHandler
  │
  ├─ update order_read_summary
  └─ update Elasticsearch orders index
```

### 3.10 Eventual Consistency

Trong EDA, các service thường không nhất quán ngay lập tức.

Ví dụ:

```text
T1: Order được tạo
T2: order.created được publish
T3: Inventory trừ kho
T4: Invoice tạo hóa đơn
T5: Order status cập nhật COMPLETED
```

Từ T1 đến T5, order có thể tạm thời ở trạng thái `PENDING` hoặc `CREATED`.

Sau khi các event xử lý xong, hệ thống đạt trạng thái cuối.

---

## 4. Hệ thống này có sử dụng EDA không?

Có.

Hệ thống DoGoo hiện tại **có sử dụng Event-Driven Architecture rõ ràng**.

Công nghệ chính:

```text
Apache Kafka
Spring Kafka
Kafka Producer
Kafka Consumer
Kafka Topic
Consumer Group
JSON message payload
```

EDA được dùng ở hai nhóm lớn:

```text
1. Saga events       → xử lý nghiệp vụ tạo order qua nhiều service
2. Projection events → đồng bộ read model cho CQRS
```

---

## 5. Các nhóm event trong hệ thống

### 5.1 Saga events

Saga events dùng để điều phối nghiệp vụ liên service.

| Topic | Producer | Consumer | Ý nghĩa |
|---|---|---|---|
| `order.created` | `order-service` | `inventory-service`, `invoice-service`, `notification-service` | Order mới được tạo |
| `inventory.deducted` | `inventory-service` | `order-service` | Trừ kho thành công |
| `inventory.failed` | `inventory-service` | `order-service` | Trừ kho thất bại |
| `invoice.generated` | `invoice-service` | `order-service` | Invoice đã được tạo |

### 5.2 Projection events

Projection events dùng để đồng bộ read model cho CQRS.

| Topic | Producer | Consumer group | Read model được cập nhật |
|---|---|---|---|
| `order.events` | `order-service` | `order-read-projection` | `order_read_summary`, Elasticsearch `orders` |
| `inventory.events` | `inventory-service` | `inventory-read-projection` | Redis `stock:availability:{sku}`, Elasticsearch `inventory_stock` |
| `product.events` | `product-service` | `product-read-projection` | Elasticsearch `products` |

### 5.3 Phân biệt hai nhóm event

```text
Saga events
  └─ trả lời câu hỏi: service khác cần làm gì sau khi nghiệp vụ xảy ra?

Projection events
  └─ trả lời câu hỏi: read model cần cập nhật như thế nào sau khi dữ liệu thay đổi?
```

---

## 6. Sơ đồ tổng quan phát, truyền và nhận Kafka message

```text
                           ┌─────────────────────────────┐
                           │      Producer Service       │
                           │ Order / Inventory / Product │
                           └──────────────┬──────────────┘
                                          │
                                          │ 1. publish event
                                          │    kafkaTemplate.send(topic, key, payload)
                                          ▼
                           ┌─────────────────────────────┐
                           │        Kafka Broker         │
                           │                             │
                           │  ┌───────────────────────┐  │
                           │  │        Topic          │  │
                           │  │ order.created         │  │
                           │  │ inventory.deducted    │  │
                           │  │ order.events          │  │
                           │  │ product.events        │  │
                           │  └───────────┬───────────┘  │
                           └──────────────┼──────────────┘
                                          │
                                          │ 2. Kafka lưu message,
                                          │    quản lý offset theo consumer group
                                          │
             ┌────────────────────────────┼────────────────────────────┐
             │                            │                            │
             ▼                            ▼                            ▼
┌──────────────────────┐     ┌──────────────────────┐     ┌──────────────────────┐
│   Consumer Group A   │     │   Consumer Group B   │     │   Consumer Group C   │
│ inventory-group      │     │ invoice-group        │     │ notification-group   │
└──────────┬───────────┘     └──────────┬───────────┘     └──────────┬───────────┘
           │                            │                            │
           ▼                            ▼                            ▼
┌──────────────────────┐     ┌──────────────────────┐     ┌──────────────────────┐
│ inventory-service    │     │ invoice-service      │     │ notification-service │
│ @KafkaListener       │     │ @KafkaListener       │     │ @KafkaListener       │
│ deduct stock         │     │ generate invoice     │     │ send notification    │
└──────────────────────┘     └──────────────────────┘     └──────────────────────┘
```

Ý nghĩa:

```text
Producer phát message vào topic.
Kafka lưu message trong topic.
Consumer group quyết định nhóm consumer nào nhận message.
Các group khác nhau đều nhận được cùng một message.
Mỗi group có offset riêng.
```

---

## 7. Flow Kafka Saga khi tạo Order

### 7.1 Toàn cảnh

```text
[Client / React UI / Swagger]
          │
          │ POST /api/orders
          ▼
[API Gateway]
          │ validate JWT, inject X-User-Id
          ▼
[Order Service]
          │
          ├─ [1] Lưu Order vào order_db
          │      status = PENDING / CREATED
          │
          ├─ [2] Publish Saga event
          │      topic: order.created
          │      key: orderId
          │
          └─ [3] Publish Projection event
                 topic: order.events
                 eventType: OrderCreatedEvent

                          Kafka
                            │
                            │ topic: order.created
          ┌─────────────────┼─────────────────┐
          ▼                 ▼                 ▼
[Inventory Service]  [Invoice Service]  [Notification Service]
 consume event       consume event       consume event
 deduct stock        create invoice      send notification/log
          │                 │
          │                 └─ publish invoice.generated
          │
          ├─ nếu đủ hàng
          │    └─ publish inventory.deducted
          │
          └─ nếu thiếu hàng
               └─ publish inventory.failed

                          Kafka
                            │
                            │ inventory.deducted / inventory.failed / invoice.generated
                            ▼
                    [Order Service]
                    consume response events
                            │
                            ├─ inventory.deducted + invoice.generated → COMPLETED
                            └─ inventory.failed                       → FAILED
                            │
                            ▼
                    WebSocket push status → Client
```

### 7.2 Nhìn theo publish/consume

```text
1. order-service publish order.created
   ├─ inventory-service consume → deduct stock
   ├─ invoice-service consume   → create invoice
   └─ notification-service consume → send notification

2. inventory-service publish inventory.deducted hoặc inventory.failed
   └─ order-service consume → update inventory state in order saga

3. invoice-service publish invoice.generated
   └─ order-service consume → update invoice state in order saga

4. order-service đủ điều kiện thì update order status
   ├─ COMPLETED nếu inventory OK + invoice OK
   └─ FAILED nếu inventory failed
```

---

## 8. Flow Kafka Projection cho CQRS

### 8.1 Order projection

```text
[OrderCommandService]
  │
  ├─ ghi order_db
  │
  └─ publish ProjectionEventEnvelope
       topic: order.events
       eventType: OrderCreatedEvent / OrderStatusChangedEvent
       aggregateId: orderId
       payload: event data
              │
              ▼
          [Kafka]
       topic: order.events
              │
              ▼
[OrderProjectionConsumer]
 groupId: order-read-projection
              │
              ▼
[OrderProjectionHandler]
              │
              ├─ upsert PostgreSQL table: order_read_summary
              └─ upsert Elasticsearch index: orders
```

### 8.2 Inventory projection

```text
[InventoryCommandService]
  │
  ├─ ghi inventory_db
  │
  └─ publish ProjectionEventEnvelope
       topic: inventory.events
       eventType: StockLevelChangedEvent
       aggregateId: sku
       payload: event data
              │
              ▼
          [Kafka]
       topic: inventory.events
              │
              ▼
[InventoryProjectionConsumer]
 groupId: inventory-read-projection
              │
              ▼
[InventoryProjectionHandler]
              │
              ├─ update Redis key: stock:availability:{sku}
              └─ upsert Elasticsearch index: inventory_stock
```

### 8.3 Product projection

```text
[ProductCommandService]
  │
  ├─ ghi product_db
  │
  ├─ evict Redis cache-aside nếu cần
  │
  └─ publish ProjectionEventEnvelope
       topic: product.events
       eventType: ProductCreatedEvent / ProductUpdatedEvent / ProductDeletedEvent
       aggregateId: productId
       payload: event data
              │
              ▼
          [Kafka]
       topic: product.events
              │
              ▼
[ProductProjectionConsumer]
 groupId: product-read-projection
              │
              ▼
[ProductProjectionHandler]
              │
              ├─ ProductCreatedEvent → tạo Elasticsearch document
              ├─ ProductUpdatedEvent → cập nhật Elasticsearch document
              └─ ProductDeletedEvent → xóa Elasticsearch document
```

---

## 9. Cách Kafka truyền message trong hệ thống

Một message Kafka trong hệ thống đi qua các bước:

```text
[1] Producer tạo event object
       │
       ▼
[2] Producer serialize event thành JSON
       │
       ▼
[3] Producer gửi message vào Kafka topic
       │
       ▼
[4] Kafka lưu message trong topic partition
       │
       ▼
[5] Consumer trong consumer group poll message
       │
       ▼
[6] Consumer deserialize JSON thành object/event envelope
       │
       ▼
[7] Consumer xử lý nghiệp vụ hoặc projection
       │
       ▼
[8] Consumer commit offset sau khi xử lý thành công
```

Sơ đồ:

```text
┌──────────────┐
│ Event Object │
└──────┬───────┘
       │ serialize JSON
       ▼
┌──────────────┐
│ KafkaMessage │
│ key          │
│ value        │
│ topic        │
└──────┬───────┘
       │ send
       ▼
┌──────────────┐
│ Kafka Topic  │
│ Partition    │
│ Offset       │
└──────┬───────┘
       │ poll
       ▼
┌──────────────┐
│ Consumer     │
│ groupId      │
│ offset       │
└──────┬───────┘
       │ handle
       ▼
┌──────────────┐
│ DB / Redis / │
│ ES / WebSock │
└──────────────┘
```

---

## 10. Consumer Group và vì sao mỗi service đều nhận được message

Kafka phân phối message theo **consumer group**.

### 10.1 Nhiều group khác nhau

Với topic `order.created`:

```text
Kafka topic: order.created
          │
          ├─► group: inventory-group     → inventory-service nhận message
          ├─► group: invoice-group       → invoice-service nhận message
          └─► group: notification-group  → notification-service nhận message
```

Vì ba group khác nhau, cùng một event `order.created` được deliver cho cả ba service.

### 10.2 Cùng group

Nếu có nhiều instance cùng group:

```text
Kafka topic: order.created
          │
          ▼
consumer group: inventory-group
          │
          ├─ inventory-service instance 1
          └─ inventory-service instance 2
```

Kafka sẽ chia partition cho các instance trong cùng group.

Mục đích:

```text
Scale ngang consumer, nhưng mỗi message chỉ do một instance trong group xử lý.
```

### 10.3 Consumer group hiện tại trong hệ thống

| Topic | Consumer group | Service |
|---|---|---|
| `order.created` | `inventory-group` | `inventory-service` |
| `order.created` | `invoice-group` | `invoice-service` |
| `order.created` | `notification-group` | `notification-service` |
| `inventory.deducted` | `order-group` | `order-service` |
| `inventory.failed` | `order-group-failed` | `order-service` |
| `invoice.generated` | `order-group` | `order-service` |
| `order.events` | `order-read-projection` | `order-service` projection |
| `inventory.events` | `inventory-read-projection` | `inventory-service` projection |
| `product.events` | `product-read-projection` | `product-service` projection |

---

## 11. Idempotency và at-least-once delivery

Kafka thường được dùng theo cơ chế **at-least-once delivery**.

Nghĩa là:

```text
Một message có thể được xử lý nhiều hơn một lần.
```

Ví dụ:

```text
1. inventory-service nhận order.created
2. Trừ kho thành công
3. Consumer crash trước khi commit offset
4. Kafka gửi lại message order.created
```

Nếu không chống trùng, tồn kho bị trừ hai lần.

### 11.1 Cách hệ thống xử lý ở Inventory

Inventory dùng bảng `processed_orders`:

```text
Nhận orderId = 1001
  │
  ├─ Nếu processed_orders đã có 1001
  │    └─ bỏ qua, không trừ kho nữa
  │
  └─ Nếu chưa có
       ├─ trừ kho
       ├─ insert processed_orders(orderId)
       └─ publish inventory.deducted
```

### 11.2 Cách hệ thống xử lý ở Projection

Projection handler lưu `lastEventId` trong read model.

```text
Nhận eventId = abc-123
  │
  ├─ Nếu lastEventId đã là abc-123
  │    └─ bỏ qua
  │
  └─ Nếu event mới
       └─ cập nhật read model
```

Mục tiêu:

```text
Consumer xử lý lại message không làm sai dữ liệu.
```

---

## 12. EDA khác gì với DDD Architecture?

EDA và DDD là hai khái niệm khác nhau.

### 12.1 DDD tập trung vào mô hình nghiệp vụ

DDD trả lời các câu hỏi:

```text
Domain là gì?
Bounded Context nào sở hữu data nào?
Entity/Aggregate nào đại diện cho nghiệp vụ?
Rule nghiệp vụ nằm ở đâu?
```

Trong DoGoo:

```text
Order context      → order-service
Inventory context  → inventory-service
Product context    → product-service
Invoice context    → invoice-service
```

### 12.2 EDA tập trung vào cách giao tiếp

EDA trả lời các câu hỏi:

```text
Khi một việc xảy ra, service khác biết bằng cách nào?
Event nào được publish?
Topic nào được dùng?
Consumer nào nhận message?
Xử lý bất đồng bộ ra sao?
```

Trong DoGoo:

```text
Order Service publish order.created
Inventory Service consume order.created
Invoice Service consume order.created
Notification Service consume order.created
```

### 12.3 Bảng so sánh

| Tiêu chí | DDD | Event-Driven Architecture |
|---|---|---|
| Trọng tâm | Mô hình nghiệp vụ | Giao tiếp bằng event |
| Câu hỏi chính | Domain/context/aggregate là gì? | Event nào, topic nào, consumer nào? |
| Thành phần chính | Entity, Value Object, Aggregate, Repository, Bounded Context | Event, Producer, Consumer, Topic, Broker, Consumer Group |
| Công nghệ bắt buộc | Không | Thường cần Kafka/RabbitMQ/PubSub |
| Trong DoGoo | Chia service theo bounded context | Kafka Saga + CQRS projection |

---

## 13. EDA, DDD, CQRS và Saga liên hệ với nhau như thế nào?

Trong hệ thống này:

```text
DDD
  └─ giúp chia hệ thống theo nghiệp vụ:
     Order, Inventory, Product, Invoice, Notification

EDA
  └─ giúp các service giao tiếp qua Kafka event

Saga
  └─ dùng EDA để điều phối workflow tạo order qua nhiều service

CQRS
  └─ dùng EDA để cập nhật read model qua projection event
```

Sơ đồ quan hệ:

```text
                     ┌──────────────────────────┐
                     │           DDD            │
                     │ Chia bounded context     │
                     └────────────┬─────────────┘
                                  │
                                  ▼
        ┌────────────────────────────────────────────────┐
        │              Microservices                     │
        │ Order / Inventory / Product / Invoice          │
        └───────────────────────┬────────────────────────┘
                                │
                                ▼
                     ┌──────────────────────────┐
                     │           EDA            │
                     │ Giao tiếp bằng Kafka     │
                     └────────────┬─────────────┘
                                  │
                 ┌────────────────┴────────────────┐
                 ▼                                 ▼
        ┌──────────────────┐              ┌──────────────────┐
        │       Saga       │              │       CQRS       │
        │ order workflow   │              │ projection sync  │
        └──────────────────┘              └──────────────────┘
```

---

## 14. Đánh giá mức áp dụng EDA trong hệ thống

Hệ thống hiện tại áp dụng EDA khá rõ.

Đã có:

- Kafka broker làm message broker.
- Producer/consumer ở nhiều service.
- Topic riêng cho Saga.
- Topic riêng cho CQRS projection.
- Consumer group riêng theo từng service/use case.
- Xử lý bất đồng bộ khi tạo order.
- Choreography Saga không có orchestrator trung tâm.
- Eventual consistency giữa các service.
- Idempotency ở Inventory bằng `processed_orders`.
- Idempotency ở projection bằng `lastEventId`.

Còn thiếu hoặc có thể cải thiện:

- Chưa có Outbox Pattern để đảm bảo DB write và Kafka publish atomic.
- Chưa có Dead Letter Queue rõ ràng cho message lỗi.
- Chưa có retry policy chuyên biệt cho từng consumer.
- Chưa có schema registry cho event contract.
- Chưa có distributed tracing đầy đủ để trace event qua nhiều service.
- Chưa có monitoring/alerting chuyên sâu cho consumer lag.

Đánh giá ngắn:

```text
Mức áp dụng Event-Driven Architecture hiện tại: 7 / 10
```

So với DDD, EDA trong hệ thống này rõ ràng hơn vì Kafka flow đã được triển khai thật trong code.

---

## 15. Hướng bổ sung để EDA đầy đủ hơn

Hệ thống hiện tại đã có nền tảng EDA rõ ràng:

```text
Producer → Kafka topic → Consumer → xử lý nghiệp vụ / cập nhật read model
```

Nhưng để EDA đạt mức production-ready hơn, cần bổ sung các phần sau:

```text
1. Outbox Pattern
   → đảm bảo DB write và Kafka publish không bị lệch nhau

2. Dead Letter Queue
   → tách message lỗi ra khỏi luồng chính, tránh block consumer

3. Retry Policy chuyên biệt
   → retry lỗi tạm thời đúng cách, theo từng loại consumer

4. Schema Registry
   → quản lý event contract và versioning

5. Distributed Tracing
   → trace một request/event qua nhiều service và topic

6. Monitoring/Alerting cho Consumer Lag
   → phát hiện consumer xử lý chậm hoặc chết
```

Các phần này cũng rất hay gặp trong phỏng vấn vì chúng trả lời câu hỏi:

```text
Làm sao vận hành Event-Driven Architecture an toàn trong production?
```

---

## 16. Outbox Pattern

### 16.1 Vấn đề: Dual Write Problem

Trong hệ thống hiện tại, command service thường làm hai việc:

```text
1. Ghi dữ liệu vào PostgreSQL
2. Publish event lên Kafka
```

Ví dụ với tạo order:

```text
OrderCommandService.createOrder()
  │
  ├─ save order vào order_db
  ├─ publish order.created
  └─ publish OrderCreatedEvent vào order.events
```

Vấn đề: DB write và Kafka publish là hai thao tác trên hai hệ thống khác nhau.

Chúng không atomic với nhau.

Kịch bản lỗi:

```text
Kịch bản A:
  DB commit thành công
  App crash trước khi publish order.created
  → Order đã tồn tại trong DB
  → Nhưng Inventory/Invoice không bao giờ nhận event
  → Order mắc kẹt PENDING

Kịch bản B:
  Kafka publish thành công
  DB commit fail
  → Consumer nhận event của order không tồn tại
  → Dữ liệu downstream bị sai
```

Đây gọi là **Dual Write Problem**.

### 16.2 Outbox Pattern là gì?

**Outbox Pattern** giải quyết bằng cách ghi event vào một bảng `outbox` trong cùng transaction với business data.

```text
Transaction {
  INSERT INTO orders (...)
  INSERT INTO outbox (...)
}
COMMIT
```

Sau đó một tiến trình riêng đọc bảng `outbox` và publish event lên Kafka.

```text
Outbox Publisher
  │
  ├─ SELECT outbox WHERE published = false
  ├─ publish message lên Kafka
  └─ UPDATE outbox SET published = true
```

Vì `orders` và `outbox` nằm cùng PostgreSQL transaction, hệ thống đảm bảo:

```text
Nếu order được lưu → event outbox cũng được lưu.
Nếu transaction rollback → cả order và event đều không có.
```

### 16.3 Sơ đồ Outbox Pattern

```text
Client
  │ POST /api/orders
  ▼
OrderCommandService
  │
  ▼
┌────────────────────────────────────────────┐
│ PostgreSQL Transaction                     │
│                                            │
│  1. INSERT orders                          │
│  2. INSERT outbox_events                   │
│                                            │
│  COMMIT                                    │
└───────────────────┬────────────────────────┘
                    │
                    ▼
          Outbox table có event chưa publish
                    │
                    ▼
          OutboxPollingPublisher
                    │
                    ├─ đọc event chưa publish
                    ├─ publish Kafka topic
                    └─ mark published = true
                    │
                    ▼
                  Kafka
                    │
                    ▼
             Consumer Service
```

### 16.4 Polling Publisher vs Debezium CDC

Có hai cách publish outbox event.

| Cách | Mô tả | Ưu điểm | Nhược điểm |
|---|---|---|---|
| Polling Publisher | Scheduled job đọc bảng outbox | Dễ làm, dễ debug | Poll DB liên tục, delay nhỏ |
| Debezium CDC | Đọc PostgreSQL WAL/transaction log | Gần real-time, không poll DB | Cần thêm Debezium connector, vận hành phức tạp hơn |

Với project DoGoo, hướng phù hợp ban đầu:

```text
Dùng Polling Publisher trước.
Sau này nếu lưu lượng cao thì nâng lên Debezium CDC.
```

### 16.5 Áp dụng vào DoGoo

Bảng gợi ý:

```sql
CREATE TABLE outbox_events (
    id BIGSERIAL PRIMARY KEY,
    aggregate_type VARCHAR(100) NOT NULL,
    aggregate_id VARCHAR(100) NOT NULL,
    topic VARCHAR(255) NOT NULL,
    event_type VARCHAR(255) NOT NULL,
    payload JSONB NOT NULL,
    status VARCHAR(50) NOT NULL DEFAULT 'PENDING',
    retry_count INT NOT NULL DEFAULT 0,
    created_at TIMESTAMP NOT NULL,
    published_at TIMESTAMP NULL,
    last_error TEXT NULL
);
```

Order create sau khi có outbox:

```text
OrderCommandService.createOrder()
  │
  └─ trong cùng transaction:
       ├─ save Order
       ├─ insert outbox event: order.created
       └─ insert outbox event: order.events / OrderCreatedEvent

OutboxPublisher
  │
  ├─ publish order.created
  └─ publish order.events
```

Nên áp dụng trước cho:

```text
1. order-service
   Vì đây là entry point Saga, mất order.created là lỗi nghiêm trọng nhất.

2. inventory-service
   Vì inventory.deducted / inventory.failed quyết định trạng thái order.

3. invoice-service
   Vì invoice.generated quyết định hoàn tất order.

4. product-service projection events
   Ít nghiêm trọng hơn, vì có thể backfill Elasticsearch.
```

### 16.6 Câu hỏi phỏng vấn thường gặp

#### Q: Làm sao đảm bảo DB write và Kafka publish atomic?

Trả lời:

```text
Dùng Outbox Pattern.
Thay vì publish Kafka trực tiếp trong transaction, ghi event vào outbox table cùng transaction với business data.
Một publisher riêng đọc outbox và publish lên Kafka sau.
```

#### Q: Dual Write Problem là gì?

Trả lời:

```text
Dual Write Problem xảy ra khi service phải ghi vào hai hệ thống khác nhau, ví dụ PostgreSQL và Kafka.
Nếu một thao tác thành công còn thao tác kia thất bại, hệ thống bị inconsistent.
```

#### Q: Outbox có đảm bảo exactly-once không?

Trả lời:

```text
Không hoàn toàn.
Outbox đảm bảo event không bị mất nếu DB commit thành công.
Nhưng publisher có thể publish trùng nếu crash sau publish nhưng trước mark published.
Vì vậy consumer vẫn phải idempotent.
```

#### Q: Polling Outbox và CDC khác nhau thế nào?

Trả lời:

```text
Polling Outbox dùng scheduled job query bảng outbox.
CDC dùng Debezium đọc transaction log của database.
Polling đơn giản hơn, CDC real-time hơn nhưng phức tạp vận hành hơn.
```

---

## 17. Dead Letter Queue

### 17.1 Vấn đề: Poison Pill Message

Một message có thể luôn fail khi consumer xử lý.

Ví dụ:

```text
Message có format sai
Event thiếu field bắt buộc
Business data không hợp lệ
Consumer code có bug với case đặc biệt
```

Nếu consumer cứ retry mãi, partition có thể bị kẹt.

```text
Kafka partition:
  [msg 1 OK] [msg 2 FAIL mãi] [msg 3 OK] [msg 4 OK]
                        ↑
                        consumer kẹt ở đây
```

Message kiểu này gọi là **Poison Pill Message**.

### 17.2 Dead Letter Queue là gì?

**Dead Letter Queue (DLQ)** hoặc **Dead Letter Topic (DLT)** là topic riêng chứa message xử lý lỗi sau khi retry nhiều lần vẫn thất bại.

Flow:

```text
Consumer nhận message
  │
  ├─ xử lý thành công
  │    └─ commit offset
  │
  └─ xử lý fail
       │
       ├─ retry 1
       ├─ retry 2
       ├─ retry 3
       │
       └─ vẫn fail
            ├─ publish message sang *.DLT
            └─ commit offset message gốc
```

Nhờ vậy consumer không bị block bởi message lỗi.

### 17.3 Sơ đồ DLQ

```text
Kafka topic: order.created
          │
          ▼
InventoryConsumer
          │
          ├─ handle OK
          │    └─ commit offset
          │
          └─ handle FAIL
               │
               ├─ retry with backoff
               │
               └─ retry hết vẫn fail
                    │
                    ▼
              Kafka topic: order.created.DLT
                    │
                    ▼
              Operator inspect / fix / replay
```

### 17.4 Áp dụng vào DoGoo

Các DLQ nên có:

| Consumer | Topic chính | DLQ đề xuất | Lý do |
|---|---|---|---|
| `InventoryConsumer` | `order.created` | `order.created.DLT` | Trừ kho lỗi không được block toàn bộ Saga |
| `InvoiceConsumer` | `order.created` | `order.created.DLT` | Tạo invoice lỗi cần inspect |
| `NotificationConsumer` | `order.created` | `order.created.DLT` | Notification lỗi không nên block |
| `OrderProjectionConsumer` | `order.events` | `order.events.DLT` | Projection lỗi cần replay sau |
| `InventoryProjectionConsumer` | `inventory.events` | `inventory.events.DLT` | Redis/ES lỗi cần retry/replay |
| `ProductProjectionConsumer` | `product.events` | `product.events.DLT` | Product index lỗi cần replay |
| `InventoryEventConsumer` | `inventory.deducted`, `inventory.failed` | `inventory.deducted.DLT`, `inventory.failed.DLT` | Order status update không được mất |
| `InvoiceEventConsumer` | `invoice.generated` | `invoice.generated.DLT` | Order completion phụ thuộc invoice |

Với Spring Kafka, có thể dùng:

```java
@Bean
DefaultErrorHandler errorHandler(KafkaTemplate<Object, Object> kafkaTemplate) {
    DeadLetterPublishingRecoverer recoverer =
            new DeadLetterPublishingRecoverer(kafkaTemplate);

    ExponentialBackOffWithMaxRetries backoff =
            new ExponentialBackOffWithMaxRetries(3);
    backoff.setInitialInterval(1000L);
    backoff.setMultiplier(2.0);
    backoff.setMaxInterval(10000L);

    return new DefaultErrorHandler(recoverer, backoff);
}
```

### 17.5 Replay DLQ

DLQ không phải là nơi vứt bỏ message.

Quy trình đúng:

```text
1. Message vào DLT
2. Alert cho team
3. Inspect payload + exception
4. Fix nguyên nhân:
   - fix data
   - fix code
   - fix schema
   - fix downstream dependency
5. Replay message từ DLT về topic gốc
6. Consumer xử lý lại
```

Replay chỉ an toàn nếu consumer idempotent.

Trong DoGoo:

```text
Inventory replay an toàn hơn nhờ processed_orders.
Projection replay an toàn hơn nhờ lastEventId.
```

### 17.6 Câu hỏi phỏng vấn thường gặp

#### Q: Poison pill message là gì?

Trả lời:

```text
Là message luôn làm consumer fail. Nếu không có DLQ, consumer có thể retry mãi và block partition.
```

#### Q: DLQ khác retry như thế nào?

Trả lời:

```text
Retry dùng cho lỗi tạm thời.
DLQ là nơi chứa message sau khi retry hết vẫn fail, để inspect và replay sau.
```

#### Q: Message vào DLQ rồi xử lý thế nào?

Trả lời:

```text
Không bỏ qua ngay. Cần monitor DLQ, inspect lỗi, fix nguyên nhân rồi replay nếu message còn hợp lệ.
```

---

## 18. Retry Policy chuyên biệt

### 18.1 Vấn đề

Không phải consumer nào cũng nên retry giống nhau.

Ví dụ:

```text
InventoryConsumer     → quan trọng, ảnh hưởng order status
ProductProjection     → ít critical hơn, có thể backfill
NotificationConsumer  → side-effect, không nên giữ flow quá lâu
```

Nếu dùng một retry policy chung, sẽ có vấn đề:

```text
Retry quá ít  → mất event tạm thời
Retry quá nhiều → block consumer lâu, tăng lag
Retry lỗi logic → vô ích
```

### 18.2 Retry Policy là gì?

Retry policy quy định:

```text
Retry bao nhiêu lần?
Chờ bao lâu giữa các lần retry?
Exception nào được retry?
Exception nào không retry mà đưa thẳng vào DLQ?
```

Các chiến lược phổ biến:

```text
Fixed backoff
  → retry mỗi 2 giây

Exponential backoff
  → 1s, 2s, 4s, 8s

Exponential backoff + jitter
  → 1s + random, 2s + random, 4s + random
```

### 18.3 Retryable vs Non-retryable Exception

Retryable:

```text
DB timeout
Network timeout
Kafka temporary unavailable
Elasticsearch 503
Redis connection timeout
Optimistic locking conflict có thể retry
```

Non-retryable:

```text
Message thiếu field bắt buộc
IllegalArgumentException do data sai
Validation error
Business rule fail không thể tự hồi phục
Schema mismatch không tương thích
```

Non-retryable nên đi thẳng DLQ.

### 18.4 Policy đề xuất cho DoGoo

| Consumer | Retry | Backoff | Ghi chú |
|---|---|---|---|
| `InventoryConsumer` | 5 lần | exponential 2s → 16s | Saga critical |
| `InvoiceConsumer` | 5 lần | exponential 2s → 16s | Saga critical |
| `InventoryEventConsumer` | 5 lần | exponential 2s → 16s | Order status phụ thuộc event này |
| `InvoiceEventConsumer` | 5 lần | exponential 2s → 16s | Order completion phụ thuộc invoice |
| `OrderProjectionConsumer` | 3 lần | exponential 1s → 4s | Read model có fallback DB |
| `InventoryProjectionConsumer` | 3 lần | exponential 1s → 4s | Redis/ES có thể rebuild |
| `ProductProjectionConsumer` | 3 lần | exponential 1s → 4s | ES index có thể backfill |
| `NotificationConsumer` | 2 lần | fixed 2s | Side-effect, không critical |

### 18.5 Sơ đồ retry + DLQ

```text
Consumer handle message
          │
          ├─ OK
          │   └─ commit offset
          │
          └─ FAIL
              │
              ├─ Retryable exception?
              │       │
              │       ├─ Có
              │       │   ├─ retry 1 after 1s
              │       │   ├─ retry 2 after 2s
              │       │   ├─ retry 3 after 4s
              │       │   └─ vẫn fail → DLT
              │       │
              │       └─ Không
              │           └─ gửi thẳng DLT
              │
              └─ commit offset sau khi publish DLT
```

### 18.6 Câu hỏi phỏng vấn thường gặp

#### Q: Tại sao dùng exponential backoff?

Trả lời:

```text
Vì nếu service downstream đang lỗi, retry liên tục sẽ làm nó quá tải hơn.
Exponential backoff giảm tần suất retry, cho hệ thống thời gian recovery.
```

#### Q: Jitter là gì?

Trả lời:

```text
Jitter là random delay thêm vào backoff.
Nó tránh việc nhiều consumer retry đồng loạt cùng lúc, gây thundering herd.
```

#### Q: Retry có gây duplicate processing không?

Trả lời:

```text
Có thể.
Vì vậy consumer phải idempotent.
Trong DoGoo, Inventory dùng processed_orders, Projection dùng lastEventId.
```

---

## 19. Schema Registry

### 19.1 Vấn đề: Event Contract Evolution

Event payload thay đổi theo thời gian.

Ví dụ ban đầu:

```json
{
  "orderId": 1001,
  "customerId": "1",
  "items": []
}
```

Sau đó thêm field:

```json
{
  "orderId": 1001,
  "customerId": "1",
  "items": [],
  "shippingAddress": "HCM"
}
```

Nếu consumer cũ không hiểu field mới thì có thể vẫn ổn.

Nhưng nếu producer đổi tên field hoặc xóa field:

```json
{
  "id": 1001,
  "customer": "1"
}
```

consumer cũ có thể fail vì đang cần `orderId`, `customerId`.

### 19.2 Schema Registry là gì?

**Schema Registry** là nơi lưu schema của event.

Nó giúp:

```text
1. Quản lý event contract
2. Versioning event schema
3. Kiểm tra compatibility trước khi deploy schema mới
4. Giúp producer/consumer serialize/deserialize an toàn hơn
```

Công nghệ thường dùng:

```text
Confluent Schema Registry + Avro
Apicurio Registry + Avro/Protobuf/JSON Schema
Protobuf schema registry
JSON Schema registry
```

### 19.3 Cách hoạt động

```text
Producer
  │
  ├─ có event schema
  ├─ register schema với Schema Registry
  ├─ Registry check compatibility
  └─ publish message kèm schema id

Kafka
  │
  └─ lưu binary payload + schema id

Consumer
  │
  ├─ đọc schema id từ message
  ├─ fetch schema từ Schema Registry
  ├─ deserialize payload đúng version
  └─ xử lý event
```

Sơ đồ:

```text
┌──────────────┐
│ Producer     │
└──────┬───────┘
       │ register/check schema
       ▼
┌──────────────┐
│ Schema       │
│ Registry     │
└──────┬───────┘
       │ schema id
       ▼
┌──────────────┐
│ Kafka Topic  │
│ payload + id │
└──────┬───────┘
       │ read schema id
       ▼
┌──────────────┐
│ Consumer     │
└──────────────┘
```

### 19.4 Compatibility

Các kiểu compatibility hay gặp:

| Loại | Ý nghĩa | Ví dụ an toàn |
|---|---|---|
| Backward | Schema mới đọc được data cũ | Thêm field optional có default |
| Forward | Schema cũ đọc được data mới | Consumer cũ bỏ qua field mới |
| Full | Vừa backward vừa forward | Thay đổi rất hạn chế |

Quy tắc thực tế:

```text
Thêm field mới → nên optional hoặc có default.
Xóa field → nguy hiểm nếu consumer còn dùng.
Đổi tên field → thường là breaking change.
Đổi type field → thường là breaking change.
```

### 19.5 Áp dụng vào DoGoo

Hiện tại DoGoo dùng JSON event payload.

Rủi ro:

```text
Producer đổi cấu trúc OrderCreatedEvent
→ Inventory/Invoice/Notification consumer có thể fail runtime
→ Không có cơ chế chặn từ lúc build/deploy
```

Nếu thêm Schema Registry:

```text
OrderCreatedEvent v1 được đăng ký
OrderCreatedEvent v2 muốn thêm field required
→ Registry check compatibility
→ Nếu breaking change thì reject
```

Nên áp dụng trước cho các event public giữa service:

```text
order.created
inventory.deducted
inventory.failed
invoice.generated
```

Projection events nội bộ có thể làm sau:

```text
order.events
inventory.events
product.events
```

### 19.6 Câu hỏi phỏng vấn thường gặp

#### Q: Làm sao quản lý thay đổi event payload mà không làm hỏng consumer cũ?

Trả lời:

```text
Dùng Schema Registry và compatibility rule.
Khi thêm field, đặt optional/default.
Tránh đổi tên/xóa field required.
```

#### Q: Backward compatibility là gì?

Trả lời:

```text
Schema mới vẫn đọc được message cũ.
Ví dụ thêm một field optional có default value.
```

#### Q: Kafka dùng OpenAPI giống REST được không?

Trả lời:

```text
REST thường dùng OpenAPI/Swagger để mô tả contract.
Kafka thường dùng Schema Registry với Avro/Protobuf/JSON Schema để quản lý event contract.
```

---

## 20. Distributed Tracing

### 20.1 Vấn đề

Một request tạo order đi qua nhiều service và topic:

```text
Client
  → API Gateway
  → Order Service
  → Kafka order.created
  → Inventory Service
  → Kafka inventory.deducted
  → Order Service
  → WebSocket
```

Nếu order bị chậm hoặc fail, khó biết lỗi nằm ở đâu nếu chỉ đọc log riêng lẻ từng service.

Cần một ID chung để nối toàn bộ flow.

### 20.2 Distributed Tracing là gì?

**Distributed Tracing** giúp trace một request qua nhiều service.

Khái niệm chính:

```text
Trace
  = toàn bộ hành trình của một request/event flow

Span
  = một bước xử lý trong trace

Trace ID
  = ID chung cho toàn bộ flow

Span ID
  = ID riêng của từng bước
```

Ví dụ:

```text
TraceId: abc-123
  ├─ Gateway route request
  ├─ OrderService.createOrder
  ├─ Kafka publish order.created
  ├─ InventoryService.deductStock
  ├─ InvoiceService.createInvoice
  └─ OrderService.markCompleted
```

### 20.3 Cách trace đi qua Kafka

HTTP truyền trace qua header:

```text
traceparent: 00-<trace-id>-<span-id>-01
```

Kafka cũng có header.

Producer inject trace context vào Kafka header.

Consumer extract trace context từ Kafka header và tiếp tục tạo span mới.

```text
HTTP Request
  │ traceparent header
  ▼
Order Service
  │ Kafka header: traceparent
  ▼
Kafka topic: order.created
  │ Kafka header: traceparent
  ▼
Inventory Service
  │ cùng traceId
  ▼
Deduct stock span
```

### 20.4 Sơ đồ tracing trong DoGoo

```text
TraceId = T-1001

Client
  │
  ▼
API Gateway
  span: gateway.route
  │
  ▼
Order Service
  span: order.create
  │
  ├─ publish order.created
  │  Kafka header: traceparent = T-1001
  │
  ▼
Kafka
  topic: order.created
  │
  ├─► Inventory Service
  │    span: inventory.deductStock
  │
  ├─► Invoice Service
  │    span: invoice.createInvoice
  │
  └─► Notification Service
       span: notification.send

Inventory Service
  │ publish inventory.deducted
  │ Kafka header: traceparent = T-1001
  ▼
Order Service
  span: order.handleInventoryResult

Invoice Service
  │ publish invoice.generated
  │ Kafka header: traceparent = T-1001
  ▼
Order Service
  span: order.handleInvoiceGenerated
```

### 20.5 Công nghệ đề xuất

Với Spring Boot 3:

```text
Micrometer Tracing
OpenTelemetry
Zipkin / Jaeger / Grafana Tempo
```

Ví dụ config dev với Zipkin:

```yaml
management:
  tracing:
    sampling:
      probability: 1.0
  zipkin:
    tracing:
      endpoint: http://localhost:9411/api/v2/spans
```

Trong production không nên sample 100% nếu traffic cao.

```text
Dev: 100%
Prod: 1% - 10%, hoặc tail-based sampling cho request lỗi/chậm
```

### 20.6 Correlation ID vs Trace ID

| Khái niệm | Ý nghĩa |
|---|---|
| Correlation ID | ID nghiệp vụ để nối log, ví dụ `orderId=1001` |
| Trace ID | ID observability do tracing system sinh ra |

Nên log cả hai:

```text
traceId=abc-123 orderId=1001 eventType=OrderCreatedEvent
```

### 20.7 Câu hỏi phỏng vấn thường gặp

#### Q: Làm sao debug một flow async đi qua Kafka?

Trả lời:

```text
Dùng distributed tracing.
Trace context được truyền qua HTTP header và Kafka header.
Mỗi service tạo span và gửi về Zipkin/Jaeger/Tempo.
```

#### Q: Trace và Span khác nhau thế nào?

Trả lời:

```text
Trace là toàn bộ request.
Span là một bước nhỏ trong request đó.
Một trace gồm nhiều span có quan hệ parent-child.
```

#### Q: Kafka async thì trace context truyền thế nào?

Trả lời:

```text
Thông qua Kafka headers, thường theo chuẩn W3C traceparent.
Producer inject header, consumer extract header.
```

---

## 21. Monitoring và Alerting cho Consumer Lag

### 21.1 Vấn đề

Consumer có thể xử lý chậm hơn tốc độ producer tạo message.

Khi đó consumer bị tụt lại.

Ví dụ:

```text
inventory-read-projection consumer chết
  → inventory.events không được xử lý
  → Redis stock:availability:{sku} không cập nhật
  → Client thấy tồn kho cũ
```

Nếu không monitor, chỉ phát hiện khi user báo lỗi.

### 21.2 Consumer Lag là gì?

**Consumer lag** là khoảng cách giữa offset mới nhất của topic và offset consumer đã xử lý.

```text
consumer lag = log-end-offset - current-offset
```

Sơ đồ:

```text
Kafka partition:

offset:  0   1   2   3   4   5   6   7   8   9   10
        [x] [x] [x] [x] [ ] [ ] [ ] [ ] [ ] [ ] [ ]
                         ↑                           ↑
                  current-offset               log-end-offset

lag = 10 - 4 = 6
```

Lag càng cao, consumer càng tụt hậu.

### 21.3 Monitoring stack đề xuất

```text
Kafka / Kafka JMX
  │
  ▼
kafka-exporter hoặc JMX exporter
  │
  ▼
Prometheus
  │
  ├─ Grafana dashboard
  │
  └─ Alertmanager
       └─ Slack / Email / PagerDuty
```

Metric quan trọng:

```text
kafka_consumergroup_lag
kafka_consumergroup_current_offset
kafka_topic_partition_current_offset
consumer_fetch_lag_max
DLQ topic message count
consumer error rate
processing latency
```

### 21.4 Alert đề xuất cho DoGoo

| Consumer group | Alert đề xuất | Lý do |
|---|---|---|
| `inventory-group` | lag > 10 trong 2 phút | Saga critical, order bị treo nếu inventory chậm |
| `invoice-group` | lag > 10 trong 2 phút | Invoice ảnh hưởng order completion |
| `order-group` | lag > 10 trong 2 phút | Order status update bị trễ |
| `order-group-failed` | lag > 5 trong 2 phút | Failed order cần xử lý nhanh |
| `notification-group` | lag > 1000 trong 30 phút | Side-effect, chấp nhận chậm hơn |
| `order-read-projection` | lag > 500 trong 5 phút | Read model order stale |
| `inventory-read-projection` | lag > 100 trong 5 phút | Stock availability cần gần realtime |
| `product-read-projection` | lag > 500 trong 10 phút | Product search stale nhưng ít critical hơn |

### 21.5 Nguyên nhân consumer lag cao

Các nguyên nhân thường gặp:

```text
Consumer service chết
Consumer xử lý quá chậm
DB/Redis/Elasticsearch downstream chậm
Message volume tăng đột biến
Số partition quá ít nên không scale consumer được
GC pause hoặc memory pressure
Retry quá nhiều do lỗi downstream
```

### 21.6 Cách giảm consumer lag

```text
1. Scale consumer instance
   Nhưng chỉ hiệu quả đến số partition.

2. Tăng số partition
   Cho phép nhiều consumer xử lý song song hơn.

3. Tối ưu logic consumer
   Batch write, giảm query DB, cache lookup.

4. Tối ưu downstream
   DB index, Redis connection pool, ES bulk update.

5. Tách topic theo workload
   Topic critical và non-critical không nên dùng chung consumer bottleneck.

6. Điều chỉnh retry policy
   Retry quá nhiều có thể giữ partition quá lâu.
```

### 21.7 Vì sao số partition giới hạn scale consumer?

Trong cùng một consumer group:

```text
Một partition chỉ được assign cho một consumer instance tại một thời điểm.
```

Ví dụ:

```text
Topic có 3 partition
Consumer group có 5 instance

Partition 0 → instance 1
Partition 1 → instance 2
Partition 2 → instance 3
Instance 4 → idle
Instance 5 → idle
```

Muốn scale nhiều hơn, cần tăng partition.

### 21.8 Câu hỏi phỏng vấn thường gặp

#### Q: Consumer lag là gì?

Trả lời:

```text
Consumer lag là khoảng cách giữa offset mới nhất của topic và offset consumer group đã commit.
Nó cho biết consumer đang xử lý chậm hơn producer bao nhiêu message.
```

#### Q: Lag cao thì xử lý thế nào?

Trả lời:

```text
Kiểm tra consumer còn sống không, error rate, downstream DB/Redis/ES có chậm không.
Nếu logic bình thường nhưng tải cao thì scale consumer và tăng partition nếu cần.
```

#### Q: Thêm consumer có luôn giảm lag không?

Trả lời:

```text
Không.
Trong một consumer group, số consumer xử lý hiệu quả tối đa bằng số partition.
Nếu topic có 3 partition, consumer thứ 4 trở đi sẽ idle.
```

---

## 22. Kết luận

Event-Driven Architecture là kiến trúc trong đó service giao tiếp bằng cách **publish** và **consume event**.

Trong DoGoo Order System, EDA được áp dụng qua Kafka với hai nhóm event:

```text
Saga events
  ├─ order.created
  ├─ inventory.deducted
  ├─ inventory.failed
  └─ invoice.generated

Projection events
  ├─ order.events
  ├─ inventory.events
  └─ product.events
```

Luồng Kafka chính:

```text
Producer Service
  │ publish event
  ▼
Kafka Topic
  │ store + distribute by consumer group
  ▼
Consumer Service
  │ handle event
  ▼
DB / Redis / Elasticsearch / WebSocket
```

EDA trong hệ thống này phục vụ hai mục tiêu lớn:

```text
1. Saga: điều phối workflow tạo order giữa Order, Inventory, Invoice, Notification.
2. CQRS: đồng bộ read model PostgreSQL / Redis / Elasticsearch từ projection events.
```

EDA khác DDD:

```text
DDD = cách thiết kế domain và bounded context.
EDA = cách các domain/service giao tiếp bằng event.
```

Hai kiến trúc này bổ sung cho nhau:

```text
DDD giúp chia đúng nghiệp vụ.
EDA giúp các nghiệp vụ giao tiếp lỏng lẻo, bất đồng bộ và dễ mở rộng.
```

---

> Các hướng khai thác tiếp theo:
> - Bổ sung Outbox Pattern để tránh mất event khi DB write thành công nhưng Kafka publish lỗi.
> - Thêm Dead Letter Queue cho các Kafka consumer.
> - Thêm retry/backoff policy riêng cho Saga consumer và Projection consumer.
> - Thêm event schema/versioning để quản lý thay đổi payload.
> - Thêm distributed tracing để trace một `orderId` qua nhiều topic/service.
