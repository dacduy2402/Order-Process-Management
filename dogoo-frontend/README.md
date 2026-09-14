# DoGoo Frontend

React client for the DoGoo Order Management microservices demo.

## Stack

- Vite
- React
- Ant Design

## Run

Start the backend services first, especially:

- API Gateway: `http://localhost:8080`
- Order Service WebSocket: `ws://localhost:8083/ws/orders/{orderId}`

Then run:

```bash
npm install
npm run dev
```

Open:

- React UI: `http://localhost:5173`
- Swagger UI: `http://localhost:8080/swagger-ui.html`
- Kafka UI: `http://localhost:8090`
- Eureka: `http://localhost:8761`

## Demo flow

1. Register or login.
2. Create a product.
3. Seed inventory stock for that product SKU.
4. Create an order.
5. Watch order status through WebSocket or polling until `COMPLETED`.
