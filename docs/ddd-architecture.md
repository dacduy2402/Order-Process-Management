# DDD Architecture trong DoGoo Order System

> File này giải thích **DDD (Domain-Driven Design)** là gì, và hệ thống DoGoo đang áp dụng DDD ở mức nào, phần nào đã đúng hướng DDD, phần nào chưa.

---

## Mục lục

1. [DDD là gì?](#1-ddd-là-gì)
2. [Các khái niệm chính trong DDD](#2-các-khái-niệm-chính-trong-ddd)
3. [Hệ thống này có áp dụng DDD không?](#3-hệ-thống-này-có-áp-dung-ddd-không)
4. [Những phần đã giống DDD](#4-những-phần-đã-giống-ddd)
5. [Những phần chưa phải DDD đầy đủ](#5-những-phần-chưa-phải-ddd-đầy-đủ)
6. [DDD đang được sử dụng như thế nào trong hệ thống?](#6-ddd-đang-được-sử-dụng-như-thế-nào-trong-hệ-thống)
7. [Kết luận](#7-kết-luận)

---

## 1. DDD là gì?

**DDD** = **Domain-Driven Design**.

Đây là cách thiết kế phần mềm đặt **nghiệp vụ/domain** làm trung tâm, thay vì đặt database, framework, hoặc API làm trung tâm.

Nói đơn giản:

```text
Không bắt đầu từ:
Database table → Entity → Repository → API

Mà bắt đầu từ:
Nghiệp vụ thực tế → Domain model → Use case → Persistence/API
```

Ví dụ với hệ thống order:

```text
Khách hàng tạo đơn hàng
Đơn hàng có nhiều item
Đơn hàng cần trừ kho
Đơn hàng có trạng thái: PENDING, COMPLETED, FAILED
Nếu tồn kho không đủ → order failed
Nếu trừ kho + tạo invoice thành công → order completed
```

DDD cố gắng biểu diễn các khái niệm này thành code rõ ràng.

---

## 2. Các khái niệm chính trong DDD

### 2.1 Domain

**Domain** là lĩnh vực nghiệp vụ mà hệ thống xử lý.

Trong hệ thống này:

```text
Order Management / E-commerce Order Flow
```

Các domain nhỏ hơn:

- Auth domain
- Product domain
- Order domain
- Inventory domain
- Invoice domain
- Notification domain

### 2.2 Bounded Context

**Bounded Context** là một ranh giới nghiệp vụ độc lập.

Mỗi context có model, database, rule riêng.

Trong microservices, thường mỗi service tương ứng với một bounded context.

Trong hệ thống này:

| Bounded Context | Service | Database |
|---|---|---|
| Authentication | `auth-service` | `auth_db` |
| Product Catalog | `product-service` | `product_db` |
| Order | `order-service` | `order_db` |
| Inventory | `inventory-service` | `inventory_db` |
| Invoice | `invoice-service` | `invoice_db` |
| Notification | `notification-service` | không có DB riêng hoặc chỉ side effect |

Ví dụ:

```text
Product trong product-service
```

không phải là cùng model với:

```text
OrderItem trong order-service
```

`order-service` chỉ lưu thông tin cần cho order, như `productId`, `sku`, `quantity`, `unitPrice`.

Nó không cần biết toàn bộ Product entity.

Đây là dấu hiệu tốt của Bounded Context.

### 2.3 Entity

**Entity** là object có identity riêng.

Ví dụ trong hệ thống:

- `Order`
- `OrderItem`
- `Product`
- `Stock`
- `Invoice`
- `User`

Ví dụ:

```java
public class Product {
    private Long id;
    private String sku;
    private String name;
    private String category;
    private BigDecimal price;
    private boolean active = true;
}
```

`Product` là entity vì nó có `id` và vòng đời riêng.

### 2.4 Aggregate / Aggregate Root

**Aggregate** là một cụm entity/value object được xử lý như một đơn vị nhất quán.

**Aggregate Root** là entity chính bên ngoài được phép truy cập.

Ví dụ rõ nhất trong hệ thống là Order:

```text
Order = Aggregate Root
OrderItem = Entity con nằm trong Order aggregate
```

Quan hệ:

```text
Order
 ├─ id
 ├─ customerId
 ├─ status
 ├─ totalAmount
 └─ items: List<OrderItem>
```

Trong code, `Order` có method kiểu:

```java
order.addItem(item);
```

Đây là dấu hiệu của aggregate root: `Order` quản lý `OrderItem`.

Client/service không nên tự xử lý `OrderItem` tách rời khỏi `Order`.

### 2.5 Repository

**Repository** là abstraction để lưu/lấy aggregate từ database.

Trong hệ thống:

- `OrderRepository`
- `ProductRepository`
- `StockRepository`
- `InvoiceRepository`
- `UserRepository`

Ví dụ:

```java
public interface ProductRepository extends JpaRepository<Product, Long> {
    Optional<Product> findBySku(String sku);
    List<Product> findByNameContainingIgnoreCase(String keyword);
}
```

### 2.6 Domain Event

**Domain Event** là sự kiện mô tả một điều đã xảy ra trong domain.

Trong hệ thống:

- `OrderCreatedEvent`
- `InventoryDeductedEvent`
- `InventoryDeductionFailedEvent`
- `InvoiceGeneratedEvent`
- `OrderStatusChangedEvent`
- `StockLevelChangedEvent`
- `ProductCreatedEvent`
- `ProductUpdatedEvent`
- `ProductDeletedEvent`

Ví dụ:

```text
OrderCreatedEvent = "Một order đã được tạo"
InventoryDeductedEvent = "Kho đã được trừ thành công"
ProductUpdatedEvent = "Thông tin product đã thay đổi"
```

Các event này được dùng qua Kafka.

### 2.7 Application Service

Trong DDD, **Application Service** điều phối use case.

Nó không nên chứa quá nhiều rule domain phức tạp, mà gọi domain object/repository/event producer.

Trong hệ thống hiện tại, các class sau đang đóng vai trò application service:

- `OrderCommandService`
- `OrderQueryService`
- `OrderSagaService`
- `InventoryCommandService`
- `ProductCommandService`

Ví dụ:

```text
OrderCommandService.createOrder()
```

điều phối:

```text
1. Tạo Order entity
2. Tạo OrderItem
3. Lưu Order vào DB
4. Publish Saga event order.created
5. Publish Projection event order.events
```

---

## 3. Hệ thống này có áp dụng DDD không?

Câu trả lời chính xác:

```text
Có áp dụng một phần tư duy DDD, nhưng chưa phải DDD architecture đầy đủ.
```

Nó có nhiều yếu tố giống DDD, đặc biệt sau khi tách microservices, Saga và CQRS.

Nhưng code hiện tại vẫn thiên về:

```text
Spring Boot layered architecture + microservices + CQRS/Saga
```

hơn là DDD thuần.

---

## 4. Những phần đã giống DDD

### 4.1 Có Bounded Context rõ ràng

Mỗi service đại diện cho một nghiệp vụ riêng:

```text
auth-service       → Authentication context
product-service    → Product Catalog context
order-service      → Order context
inventory-service  → Inventory context
invoice-service    → Billing/Invoice context
notification       → Notification context
```

Đây là phần DDD rõ nhất trong hệ thống.

Mỗi service có database riêng:

```text
auth_db
product_db
order_db
inventory_db
invoice_db
```

Điều này phù hợp với nguyên tắc:

```text
Mỗi bounded context sở hữu data của chính nó.
```

### 4.2 Có Aggregate đơn giản

Ví dụ Order aggregate:

```text
Order aggregate
 ├─ Order
 └─ OrderItem
```

`Order` là aggregate root.

`OrderItem` không được quản lý độc lập như một service riêng.

Điều này đúng hướng DDD.

### 4.3 Có Domain Events

Hệ thống sử dụng event để diễn đạt sự kiện nghiệp vụ:

```text
order.created
inventory.deducted
inventory.failed
invoice.generated
```

Sau CQRS còn có thêm projection events:

```text
order.events
inventory.events
product.events
```

Event giúp các bounded context giao tiếp mà không gọi trực tiếp lẫn nhau.

Ví dụ:

```text
order-service không gọi REST sang inventory-service
```

mà publish:

```text
OrderCreatedEvent
```

rồi `inventory-service` tự consume.

Đây là cách giao tiếp phù hợp với DDD + Event-Driven Architecture.

### 4.4 Có Ubiquitous Language ở mức cơ bản

Tên class phản ánh nghiệp vụ:

```text
Order
OrderItem
OrderStatus
Stock
ProcessedOrder
Invoice
Product
OrderCreatedEvent
InventoryDeductedEvent
InvoiceGeneratedEvent
```

Đây là dấu hiệu của **Ubiquitous Language** — ngôn ngữ chung giữa business và code.

Ví dụ business nói:

```text
Đơn hàng được tạo
Kho đã được trừ
Hóa đơn đã được tạo
```

Code cũng có:

```text
OrderCreatedEvent
InventoryDeductedEvent
InvoiceGeneratedEvent
```

### 4.5 CQRS vừa triển khai cũng hợp với DDD

Sau CQRS, hệ thống có:

```text
Command side → xử lý nghiệp vụ ghi
Query side   → đọc read model
Projection   → cập nhật read model từ domain/projection events
```

Điều này rất thường đi cùng DDD.

Ví dụ Order:

```text
OrderCommandService
 ├─ tạo Order aggregate
 ├─ lưu vào order_db
 ├─ publish OrderCreatedEvent
 └─ publish projection event

OrderQueryService
 ├─ đọc OrderReadSummary
 └─ fallback OrderRepository
```

---

## 5. Những phần chưa phải DDD đầy đủ

### 5.1 Entity còn là JPA entity đơn giản, chưa giàu hành vi domain

Hiện tại nhiều entity chủ yếu là data holder:

```java
@Data
@Entity
public class Product {
    private Long id;
    private String sku;
    private String name;
    private String category;
    private BigDecimal price;
    private boolean active = true;
}
```

Trong DDD mạnh hơn, entity thường chứa hành vi nghiệp vụ:

```java
product.changePrice(newPrice);
product.deactivate();
product.rename(newName);
```

Thay vì service set field trực tiếp:

```java
product.setName(updates.getName());
product.setPrice(updates.getPrice());
```

Hiện tại code vẫn khá CRUD-style.

### 5.2 Business rule chủ yếu nằm trong service, chưa nằm trong domain model

Ví dụ inventory deduct stock hiện nằm trong:

```text
InventoryCommandService.deductStock(...)
```

Rule:

```text
Nếu stock < quantity → lỗi
Nếu đủ → trừ quantity
```

DDD tốt hơn có thể đưa rule vào entity:

```java
stock.deduct(qtyPerItem);
```

Trong đó `Stock` tự bảo vệ invariant:

```java
public void deduct(int quantity) {
    if (this.quantity < quantity) {
        throw new InsufficientStockException(...);
    }
    this.quantity -= quantity;
}
```

Hiện tại entity `Stock` chủ yếu chứa field.

### 5.3 Chưa có Value Object rõ ràng

DDD thường dùng value object cho các khái niệm như:

```text
Money
Sku
Email
Quantity
OrderId
ProductId
```

Hiện tại hệ thống đang dùng primitive/string trực tiếp:

```java
String sku;
BigDecimal price;
Integer quantity;
Long productId;
String customerId;
```

DDD hơn có thể là:

```java
Sku sku;
Money price;
Quantity quantity;
CustomerId customerId;
```

Lợi ích:

- Validate tập trung.
- Tránh truyền nhầm kiểu.
- Domain rõ nghĩa hơn.

### 5.4 Package structure chưa theo DDD layering đầy đủ

Hiện tại package chủ yếu theo technical layer:

```text
controller
service
repository
entity
dto
kafka
command
query
projection
readmodel
config
```

DDD thường tổ chức rõ hơn:

```text
domain
  model
  repository
  event
application
  command
  query
  service
infrastructure
  persistence
  kafka
  redis
  elasticsearch
interfaces
  rest
  messaging
```

Ví dụ với Order service có thể refactor thành:

```text
com.dogoo.order
  domain
    model
      Order
      OrderItem
      OrderStatus
    event
      OrderCreatedEvent
      OrderStatusChangedEvent
    repository
      OrderRepository
  application
    command
      OrderCommandService
    query
      OrderQueryService
    saga
      OrderSagaService
  infrastructure
    persistence
      JpaOrderRepository
    kafka
      OrderEventProducer
      InventoryEventConsumer
      InvoiceEventConsumer
    projection
      OrderProjectionHandler
  interfaces
    rest
      OrderController
    websocket
      OrderStatusWebSocketHandler
```

Hiện tại chưa tách rõ như vậy.

### 5.5 Repository hiện tại phụ thuộc trực tiếp Spring Data JPA

Trong DDD clean hơn:

```text
Domain layer định nghĩa interface repository
Infrastructure layer implement bằng JPA
```

Ví dụ:

```java
// domain
public interface OrderRepository {
    Order save(Order order);
    Optional<Order> findById(OrderId id);
}
```

Sau đó infrastructure mới dùng Spring Data JPA.

Hiện tại:

```java
public interface OrderRepository extends JpaRepository<Order, Long> {
}
```

Nghĩa là domain/application đang phụ thuộc trực tiếp Spring Data.

Với project học tập thì chấp nhận được, nhưng chưa phải DDD sạch.

---

## 6. DDD đang được sử dụng như thế nào trong hệ thống?

### 6.1 Ở cấp microservice boundary

DDD được áp dụng tốt nhất hiện tại ở mức **bounded context**.

```text
Order context không sở hữu Product data đầy đủ
Inventory context không sở hữu Order entity
Invoice context không modify Order DB
```

Các service giao tiếp qua event.

Ví dụ:

```text
Order Service publish OrderCreatedEvent
Inventory Service consume event và xử lý Stock
Invoice Service consume event và tạo Invoice
Order Service consume event phản hồi để cập nhật status
```

Đây là kiến trúc khá phù hợp DDD.

### 6.2 Ở cấp domain event

Các thay đổi nghiệp vụ được biểu diễn bằng event:

```text
OrderCreatedEvent
InventoryDeductedEvent
InventoryDeductionFailedEvent
InvoiceGeneratedEvent
```

Sau CQRS:

```text
OrderStatusChangedEvent
StockLevelChangedEvent
ProductCreatedEvent
ProductUpdatedEvent
ProductDeletedEvent
```

Event là cách các bounded context giao tiếp mà không coupling trực tiếp.

### 6.3 Ở cấp aggregate đơn giản

Order là aggregate rõ nhất:

```text
Order aggregate root
 └─ OrderItem child entity
```

Product, Stock, Invoice hiện cũng là entity/aggregate đơn giản.

```text
Product = aggregate root của Product context
Stock = aggregate root của Inventory context
Invoice = aggregate root của Invoice context
```

Nhưng các aggregate này chưa có nhiều behavior.

### 6.4 Ở cấp application service

Các use case được gom trong service:

```text
OrderCommandService.createOrder()
InventoryCommandService.deductStock()
ProductCommandService.create()
ProductCommandService.update()
ProductCommandService.delete()
```

Các class này đang đóng vai trò application layer.

### 6.5 Ở cấp CQRS

CQRS làm rõ hơn ranh giới use case:

```text
Command side = application use case ghi
Query side = application use case đọc
Projection = infrastructure/application sync read model
```

Ví dụ Product:

```text
ProductCommandService
  - create
  - update
  - delete

ProductQueryService
  - getById
  - getBySku
  - search
  - getAll

ProductProjectionHandler
  - update Elasticsearch read model
```

---

## 7. Kết luận

Hệ thống hiện tại:

```text
Có áp dụng tư duy DDD ở mức kiến trúc microservices và event-driven,
nhưng chưa phải DDD architecture đầy đủ ở mức code/domain model.
```

Đã có:

- Bounded Context theo service
- Database-per-service
- Domain entities
- Aggregate đơn giản
- Domain events
- Event-driven communication
- Saga
- CQRS
- Application service rõ hơn sau refactor command/query

Chưa có hoặc còn yếu:

- Domain model giàu hành vi
- Value Object
- Domain service riêng
- Repository interface tách khỏi infrastructure
- Package structure theo `domain/application/infrastructure/interfaces`
- Business invariant nằm trong aggregate
- Exception/domain rule rõ ràng

Đánh giá ngắn:

```text
Mức áp dụng DDD hiện tại: 5.5 / 10
```

Nó đang là:

```text
Microservices + Event-driven + CQRS có chịu ảnh hưởng DDD
```

chưa phải:

```text
Full tactical DDD architecture
```

Nếu muốn nâng cấp tiếp, bước hợp lý nhất là refactor từng service theo hướng:

```text
domain/
application/
infrastructure/
interfaces/
```

và đưa rule nghiệp vụ vào aggregate, bắt đầu từ `order-service` và `inventory-service`.

---

> Các hướng khai thác tiếp theo:
> - Refactor `order-service` và `inventory-service` theo layered DDD (`domain/application/infrastructure/interfaces`).
> - Đưa business rule vào aggregate root (`Stock.deduct`, `Product.deactivate`, `Order.markCompleted`).
> - Thêm Value Object (`Sku`, `Money`, `Quantity`, `OrderId`).
> - Tách domain repository interface khỏi Spring Data implementation.
> - So sánh tactical DDD (Entity/VO/Aggregate/Domain Event) với strategic DDD (Bounded Context/Context Map).
