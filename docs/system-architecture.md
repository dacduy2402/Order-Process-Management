# Sơ đồ kiến trúc hệ thống DoGoo Order System

> File này mô tả kiến trúc tổng thể của hệ thống DoGoo Order System bằng sơ đồ ASCII: client, API Gateway, Eureka, microservices, database-per-service, Kafka, Redis, Elasticsearch và các luồng Saga/CQRS chính.

---

## Mục lục

1. [Kiến trúc tổng quan](#1-kiến-trúc-tổng-quan)
2. [Các thành phần chính](#2-các-thành-phần-chính)
3. [Sơ đồ hạ tầng Docker](#3-sơ-đồ-hạ-tầng-docker)
4. [Sơ đồ service discovery với Eureka](#4-sơ-đồ-service-discovery-với-eureka)
5. [Sơ đồ request synchronous qua API Gateway](#5-sơ-đồ-request-synchronous-qua-api-gateway)
6. [Sơ đồ Kafka Event-Driven Architecture](#6-sơ-đồ-kafka-event-driven-architecture)
7. [Sơ đồ Saga tạo Order](#7-sơ-đồ-saga-tạo-order)
8. [Sơ đồ CQRS read model](#8-sơ-đồ-cqrs-read-model)
9. [Sơ đồ database-per-service](#9-sơ-đồ-database-per-service)
10. [Sơ đồ port và endpoint](#10-sơ-đồ-port-và-endpoint)
11. [Tóm tắt kiến trúc](#11-tóm-tắt-kiến-trúc)

---

## 1. Kiến trúc tổng quan

Hệ thống DoGoo Order System là hệ thống microservices dùng:

```text
Spring Boot microservices
API Gateway
Eureka Service Discovery
Kafka Event-Driven Architecture
Saga choreography
CQRS read model
Database-per-service
Redis cache/read model
Elasticsearch search/read model
PostgreSQL write database
```

Sơ đồ tổng quan:

```text
                         ┌──────────────────────────────┐
                         │        Client / React UI      │
                         │      Swagger / Postman        │
                         └───────────────┬──────────────┘
                                         │ HTTP
                                         ▼
                         ┌──────────────────────────────┐
                         │          API Gateway          │
                         │          port 8080            │
                         │ - route request               │
                         │ - validate JWT                │
                         │ - inject X-User-Id            │
                         └───────────────┬──────────────┘
                                         │ lb://service-name
                                         ▼
                ┌────────────────────────────────────────────────┐
                │              Eureka Server                     │
                │              port 8761                         │
                │        Service registry/discovery              │
                └────────────────────────────────────────────────┘
                                         │
       ┌─────────────────────────────────┼─────────────────────────────────┐
       │                                 │                                 │
       ▼                                 ▼                                 ▼
┌──────────────┐                 ┌──────────────┐                 ┌──────────────┐
│ Auth Service │                 │Product Service│                │Order Service │
│  port 8081   │                 │  port 8082    │                │  port 8083   │
│ auth_db      │                 │ product_db    │                │ order_db     │
└──────┬───────┘                 └──────┬───────┘                 └──────┬───────┘
       │                                │                                │
       ▼                                ▼                                ▼
┌──────────────┐                 ┌──────────────┐                 ┌──────────────┐
│ PostgreSQL   │                 │ PostgreSQL   │                 │ PostgreSQL   │
│ auth_db      │                 │ product_db   │                 │ order_db     │
└──────────────┘                 └──────────────┘                 └──────────────┘
                                         │                                │
                                         │ Kafka events                  │ Kafka events
                                         ▼                                ▼
                                ┌────────────────────────────────────────────┐
                                │                 Kafka                      │
                                │              port 9092                     │
                                │ order.created / inventory.deducted         │
                                │ inventory.failed / invoice.generated       │
                                │ order.events / inventory.events            │
                                │ product.events                             │
                                └────────────────────────────────────────────┘
                                         ▲                    ▲
                                         │                    │
       ┌─────────────────────────────────┘                    └──────────────────────┐
       │                                                                              │
       ▼                                                                              ▼
┌───────────────────┐                                                        ┌──────────────────┐
│ Inventory Service │                                                        │ Invoice Service  │
│ port 8084         │                                                        │ port 8085        │
│ inventory_db      │                                                        │ invoice_db       │
│ Redis + ES read   │                                                        │ PostgreSQL       │
└──────┬────────────┘                                                        └──────┬───────────┘
       │                                                                            │
       ▼                                                                            ▼
┌───────────────────┐                                                        ┌──────────────────┐
│ Notification      │                                                        │ Elasticsearch    │
│ Service           │                                                        │ port 9200        │
│ port 8086         │                                                        │ orders/products  │
│ Kafka consumer    │                                                        │ inventory_stock  │
└───────────────────┘                                                        └──────────────────┘
```

---

## 2. Các thành phần chính

| Thành phần | Công nghệ | Vai trò |
|---|---|---|
| Client | React UI / Swagger / Postman | Gửi request vào hệ thống |
| API Gateway | Spring Cloud Gateway | Entry point, route request, JWT filter |
| Eureka Server | Spring Cloud Netflix Eureka | Service registry/discovery |
| Auth Service | Spring Boot + Security + JWT | Đăng ký, đăng nhập, phát JWT |
| Product Service | Spring Boot + PostgreSQL + ES | Quản lý product, publish product events |
| Order Service | Spring Boot + PostgreSQL + Kafka | Tạo order, điều phối Saga, CQRS order read model |
| Inventory Service | Spring Boot + PostgreSQL + Redis + ES + Kafka | Quản lý stock, trừ kho, projection stock |
| Invoice Service | Spring Boot + PostgreSQL + Kafka | Tạo invoice khi order created |
| Notification Service | Spring Boot + Kafka | Lắng nghe event và gửi notification |
| PostgreSQL | Docker container | Database chính cho từng service |
| Redis | Docker container | Read model/cache cho inventory |
| Elasticsearch | Docker container | Search/read model cho product/order/inventory |
| Kafka | Docker container | Message broker cho Saga và CQRS projection |
| Kafka UI | Docker container | Quan sát topic/message/consumer group |

---

## 3. Sơ đồ hạ tầng Docker

File `docker-compose.yml` chạy các service hạ tầng, không chạy Spring Boot application services.

```text
Docker Desktop
  │
  ▼
docker compose up -d
  │
  ▼
┌──────────────────────────────────────────────────────────────┐
│                         dogoo-net                            │
│                                                              │
│  ┌────────────────────┐        ┌──────────────────────────┐  │
│  │ dogoo-postgres     │        │ dogoo-redis              │  │
│  │ postgres:16-alpine │        │ redis:7-alpine           │  │
│  │ port 5432          │        │ port 6379                │  │
│  └─────────┬──────────┘        └──────────────────────────┘  │
│            │                                                 │
│            │ init-db auto creates:                           │
│            │ - auth_db                                       │
│            │ - product_db                                    │
│            │ - order_db                                      │
│            │ - inventory_db                                  │
│            │ - invoice_db                                    │
│            ▼                                                 │
│  ┌────────────────────┐        ┌──────────────────────────┐  │
│  │ dogoo-zookeeper    │◄──────►│ dogoo-kafka              │  │
│  │ port 2181 internal │        │ port 9092 host           │  │
│  └────────────────────┘        │ port 29092 container     │  │
│                                └───────────┬──────────────┘  │
│                                            │                 │
│                                            ▼                 │
│                                ┌──────────────────────────┐  │
│                                │ dogoo-kafka-ui           │  │
│                                │ port 8090                │  │
│                                └──────────────────────────┘  │
│                                                              │
│  ┌────────────────────────────────────────────────────────┐  │
│  │ dogoo-elasticsearch                                    │  │
│  │ port 9200                                              │  │
│  │ indexes: orders, products, inventory_stock             │  │
│  └────────────────────────────────────────────────────────┘  │
└──────────────────────────────────────────────────────────────┘
```

Lệnh chạy:

```powershell
cd D:\PrivateProject\Check-CV\dogoo-order-system
docker compose up -d
```

Lệnh kiểm tra:

```powershell
docker compose ps
docker exec -it dogoo-postgres psql -U dogoo -c "\l"
docker exec -it dogoo-redis redis-cli ping
docker exec -it dogoo-kafka kafka-topics --bootstrap-server localhost:9092 --list
curl http://localhost:9200/_cluster/health
```

---

## 4. Sơ đồ service discovery với Eureka

Các service không gọi nhau bằng host/port cố định. Chúng đăng ký tên service vào Eureka.

```text
                         ┌──────────────────────────────┐
                         │        Eureka Server          │
                         │        localhost:8761         │
                         └───────────────┬──────────────┘
                                         │
                 register service name + instance metadata
                                         │
       ┌─────────────────────────────────┼─────────────────────────────────┐
       │                                 │                                 │
       ▼                                 ▼                                 ▼
┌──────────────┐                 ┌──────────────┐                 ┌──────────────┐
│ auth-service │                 │product-service│                │ order-service│
│ port 8081    │                 │ port 8082     │                │ port 8083    │
└──────────────┘                 └──────────────┘                 └──────────────┘
       │                                 │                                 │
       ▼                                 ▼                                 ▼
┌──────────────┐                 ┌──────────────┐                 ┌──────────────┐
│inventory-svc │                 │invoice-svc   │                 │notification  │
│ port 8084    │                 │ port 8085    │                 │ port 8086    │
└──────────────┘                 └──────────────┘                 └──────────────┘
                                         ▲
                                         │
                                         │ lookup service by name
                                         │
                         ┌───────────────┴──────────────┐
                         │          API Gateway           │
                         │          port 8080             │
                         │ uri: lb://order-service        │
                         │ uri: lb://product-service      │
                         │ uri: lb://inventory-service    │
                         └───────────────────────────────┘
```

Ý nghĩa:

```text
Service khởi động → đăng ký vào Eureka.
API Gateway nhận request → hỏi Eureka service instance nào đang sống.
Gateway route request đến instance tương ứng.
```

---

## 5. Sơ đồ request synchronous qua API Gateway

Luồng HTTP synchronous cho request từ client.

```text
Client
  │
  │ POST /api/auth/login
  ▼
API Gateway
  │
  │ route /api/auth/** → lb://auth-service
  ▼
Auth Service
  │
  │ validate username/password
  ▼
auth_db
  │
  │ return JWT
  ▼
Client lưu token
```

Sau khi có JWT:

```text
Client
  │
  │ GET /api/products/1
  │ Authorization: Bearer <jwt>
  ▼
API Gateway
  │
  ├─ JwtAuthFilter validate token
  ├─ extract userId from token subject
  ├─ inject header X-User-Id
  │
  │ route /api/products/** → lb://product-service
  ▼
Product Service
  │
  ├─ query Product read model / fallback DB
  │
  ▼
Response về Client
```

Route chính:

| Gateway path | Downstream service | JWT |
|---|---|---|
| `/api/auth/**` | `auth-service` | Không bắt buộc |
| `/api/products/**` | `product-service` | Có |
| `/api/orders/**` | `order-service` | Có |
| `/api/inventory/**` | `inventory-service` | Có |
| `/api-docs/**` | Swagger docs proxy | Không bắt buộc |

---

## 6. Sơ đồ Kafka Event-Driven Architecture

Kafka dùng cho hai nhóm event:

```text
Saga events       → điều phối nghiệp vụ nhiều service
Projection events → đồng bộ read model cho CQRS
```

Sơ đồ producer/consumer tổng quát:

```text
┌──────────────────────┐
│ Producer Service      │
│ Order/Product/Stock   │
└───────────┬──────────┘
            │ kafkaTemplate.send(topic, key, event)
            ▼
┌──────────────────────────────────────────────────────────────┐
│                          Kafka Broker                         │
│                                                              │
│  Topics:                                                     │
│  - order.created                                             │
│  - inventory.deducted                                        │
│  - inventory.failed                                          │
│  - invoice.generated                                         │
│  - order.events                                              │
│  - inventory.events                                          │
│  - product.events                                            │
│                                                              │
│  Kafka stores messages and offsets per consumer group         │
└───────────┬──────────────────────────────────────────────────┘
            │
            │ same topic can be consumed by many groups
            │
 ┌──────────┴───────────┬─────────────────────┬─────────────────────┐
 ▼                      ▼                     ▼                     ▼
┌──────────────┐  ┌──────────────┐      ┌──────────────┐      ┌──────────────┐
│inventory     │  │invoice       │      │notification  │      │projection    │
│consumer      │  │consumer      │      │consumer      │      │consumer      │
│group         │  │group         │      │group         │      │groups        │
└──────────────┘  └──────────────┘      └──────────────┘      └──────────────┘
```

Consumer group chính:

| Consumer group | Topic | Mục đích |
|---|---|---|
| `inventory-group` | `order.created` | Trừ kho khi order được tạo |
| `invoice-group` | `order.created` | Tạo invoice khi order được tạo |
| `notification-group` | `order.created` | Gửi notification |
| `order-group` | `inventory.deducted`, `invoice.generated` | Cập nhật trạng thái order |
| `order-group-failed` | `inventory.failed` | Mark order failed |
| `order-read-projection` | `order.events` | Sync Order read model |
| `inventory-read-projection` | `inventory.events` | Sync Inventory Redis + ES |
| `product-read-projection` | `product.events` | Sync Product ES |

---

## 7. Sơ đồ Saga tạo Order

Saga hiện tại dùng choreography, không có orchestrator trung tâm.

```text
Client
  │ POST /api/orders
  ▼
API Gateway
  │ validate JWT
  ▼
Order Service
  │
  ├─ create Order(status=PENDING) in order_db
  ├─ publish Saga event: order.created
  └─ publish CQRS event: order.events / OrderCreatedEvent
  │
  ▼
Kafka topic: order.created
  │
  ├──────────────────────────┬──────────────────────────┬──────────────────────────┐
  ▼                          ▼                          ▼                          ▼
Inventory Service        Invoice Service           Notification Service       Other consumers
  │                          │                          │
  │ deduct stock             │ create invoice           │ send notification
  │                          │                          │
  ├─ success                 ├─ success                 └─ done
  │   publish                │   publish
  │   inventory.deducted     │   invoice.generated
  │
  └─ fail
      publish
      inventory.failed

Kafka response topics
  │
  ├─ inventory.deducted ─────┐
  ├─ invoice.generated ──────┼──► Order Service
  └─ inventory.failed ───────┘       │
                                      ├─ inventory failed → status FAILED
                                      └─ inventory + invoice success → status COMPLETED
```

Happy path:

```text
OrderCreatedEvent
  → InventoryDeductedEvent
  → InvoiceGeneratedEvent
  → Order COMPLETED
```

Failure path:

```text
OrderCreatedEvent
  → InventoryDeductionFailedEvent
  → Order FAILED
```

---

## 8. Sơ đồ CQRS read model

CQRS tách command side và query side.

```text
                         ┌──────────────────────────────┐
                         │            Client             │
                         └───────────────┬──────────────┘
                                         │
               ┌─────────────────────────┴─────────────────────────┐
               │                                                   │
               ▼                                                   ▼
       Command request                                      Query request
       POST/PUT/DELETE                                      GET/search
               │                                                   │
               ▼                                                   ▼
       Command Service                                      Query Service
               │                                                   │
               ▼                                                   ▼
       Write Database                                      Read Model
       PostgreSQL                                          PostgreSQL / Redis / ES
               │                                                   ▲
               │ publish projection event                          │
               ▼                                                   │
       Kafka projection topic                                      │
       order.events / inventory.events / product.events            │
               │                                                   │
               ▼                                                   │
       Projection Consumer ─────► Projection Handler ──────────────┘
```

Read model theo service:

| Service | Write DB | Read model |
|---|---|---|
| Order | `order_db` | `order_read_summary` PostgreSQL + `orders` Elasticsearch index |
| Inventory | `inventory_db` | Redis `stock:availability:{sku}` + `inventory_stock` Elasticsearch index |
| Product | `product_db` | `products` Elasticsearch index |

Order CQRS example:

```text
POST /api/orders
  │
  ▼
OrderCommandService
  │
  ├─ write order_db
  └─ publish order.events / OrderCreatedEvent
       │
       ▼
OrderProjectionConsumer
       │
       ▼
OrderProjectionHandler
       │
       ├─ upsert order_read_summary
       └─ upsert Elasticsearch index orders

GET /api/orders/{id}
  │
  ▼
OrderQueryService
  │
  ├─ read order_read_summary
  └─ fallback order_db nếu projection chưa kịp chạy
```

Inventory CQRS example:

```text
order.created
  │
  ▼
InventoryCommandService.deductStock()
  │
  ├─ update inventory_db
  └─ publish inventory.events / StockLevelChangedEvent
       │
       ▼
InventoryProjectionConsumer
       │
       ▼
InventoryProjectionHandler
       │
       ├─ update Redis key stock:availability:{sku}
       └─ update Elasticsearch index inventory_stock

GET /api/inventory/stock/{sku}
  │
  ▼
InventoryQueryService
  │
  ├─ read Redis stock:availability:{sku}
  └─ fallback inventory_db nếu Redis miss
```

Product CQRS example:

```text
POST/PUT/DELETE /api/products
  │
  ▼
ProductCommandService
  │
  ├─ write product_db
  ├─ evict Redis cache-aside nếu cần
  └─ publish product.events
       │
       ▼
ProductProjectionConsumer
       │
       ▼
ProductProjectionHandler
       │
       └─ upsert/delete Elasticsearch index products

GET/search /api/products
  │
  ▼
ProductQueryService
  │
  ├─ read Elasticsearch products
  └─ fallback product_db nếu ES miss
```

---

## 9. Sơ đồ database-per-service

Mỗi service sở hữu database/schema logic riêng.

```text
                       ┌──────────────────────────────┐
                       │        PostgreSQL             │
                       │        dogoo-postgres         │
                       └───────────────┬──────────────┘
                                       │
       ┌───────────────────────────────┼───────────────────────────────┐
       │                               │                               │
       ▼                               ▼                               ▼
┌──────────────┐               ┌──────────────┐               ┌──────────────┐
│ auth_db      │               │ product_db   │               │ order_db     │
│              │               │              │               │              │
│ users        │               │ products     │               │ orders       │
│ roles        │               │              │               │ order_items  │
└──────────────┘               └──────────────┘               │ read_summary │
                                                              └──────────────┘
       ┌───────────────────────────────┬───────────────────────────────┐
       │                               │                               │
       ▼                               ▼                               ▼
┌──────────────┐               ┌──────────────┐               ┌──────────────┐
│inventory_db  │               │ invoice_db   │               │ no DB / side │
│              │               │              │               │ effect only  │
│ stocks       │               │ invoices     │               │ notification │
│processed_ord │               │              │               │ service      │
└──────────────┘               └──────────────┘               └──────────────┘
```

Nguyên tắc:

```text
Service chỉ ghi database của chính nó.
Service không truy cập trực tiếp database của service khác.
Giao tiếp liên service qua Gateway/REST hoặc Kafka event.
```

---

## 10. Sơ đồ port và endpoint

### 10.1 Application services

| Service | Port | URL |
|---|---:|---|
| API Gateway | 8080 | `http://localhost:8080` |
| Eureka Server | 8761 | `http://localhost:8761` |
| Auth Service | 8081 | `http://localhost:8081` |
| Product Service | 8082 | `http://localhost:8082` |
| Order Service | 8083 | `http://localhost:8083` |
| Inventory Service | 8084 | `http://localhost:8084` |
| Invoice Service | 8085 | `http://localhost:8085` |
| Notification Service | 8086 | `http://localhost:8086` |

### 10.2 Infrastructure services

| Infrastructure | Port | URL / Command |
|---|---:|---|
| PostgreSQL | 5432 | `docker exec -it dogoo-postgres psql -U dogoo` |
| Redis | 6379 | `docker exec -it dogoo-redis redis-cli` |
| Kafka | 9092 | `localhost:9092` |
| Elasticsearch | 9200 | `http://localhost:9200` |
| Kafka UI | 8090 | `http://localhost:8090` |

### 10.3 Gateway routes

```text
Client gọi Gateway, không cần gọi service trực tiếp.
```

| Gateway endpoint | Route đến |
|---|---|
| `POST /api/auth/login` | `auth-service` |
| `POST /api/auth/register` | `auth-service` |
| `GET /api/products/**` | `product-service` |
| `POST /api/products/**` | `product-service` |
| `GET /api/orders/**` | `order-service` |
| `POST /api/orders/**` | `order-service` |
| `GET /api/inventory/**` | `inventory-service` |
| `/swagger-ui.html` | Gateway Swagger UI aggregation |
| `/api-docs/**` | Downstream OpenAPI docs proxy |

---

## 11. Tóm tắt kiến trúc

Kiến trúc hệ thống hiện tại:

```text
Client
  │
  ▼
API Gateway
  │
  ├─ JWT validation
  ├─ route by path
  └─ service lookup via Eureka
      │
      ▼
Spring Boot Microservices
  │
  ├─ Auth       → JWT + auth_db
  ├─ Product    → product_db + Elasticsearch products
  ├─ Order      → order_db + Kafka Saga + order read model
  ├─ Inventory  → inventory_db + Redis + Elasticsearch inventory_stock
  ├─ Invoice    → invoice_db + Kafka consumer
  └─ Notification → Kafka consumer
      │
      ▼
Kafka Event Bus
  │
  ├─ Saga topics
  │   ├─ order.created
  │   ├─ inventory.deducted
  │   ├─ inventory.failed
  │   └─ invoice.generated
  │
  └─ CQRS projection topics
      ├─ order.events
      ├─ inventory.events
      └─ product.events
```

Đặc điểm chính:

- **Microservices**: mỗi nghiệp vụ tách thành service riêng.
- **Database-per-service**: mỗi service sở hữu database riêng.
- **API Gateway**: một entry point cho client.
- **Eureka**: service discovery, route bằng `lb://service-name`.
- **Kafka**: giao tiếp bất đồng bộ giữa services.
- **Saga choreography**: xử lý order qua event, không có orchestrator trung tâm.
- **CQRS**: tách command/write model và query/read model.
- **Redis/Elasticsearch**: tối ưu read/query/search.
- **Eventual consistency**: read model có thể trễ ngắn so với write DB.

---

> Các hướng khai thác tiếp theo:
> - Vẽ thêm deployment diagram cho local Docker và production Kubernetes.
> - Bổ sung sequence diagram chi tiết cho login, create order, search product.
> - Bổ sung C4 model: Context, Container, Component.
> - Bổ sung observability architecture: logs, metrics, tracing.
