# Event-Driven Order Processing System

A robust backend system for processing orders using an event-driven architecture. This project consists of an API service that receives order requests and publishes an `OrderCreated` event, and a Consumer service that processes these events asynchronously.

## Architecture Overview

- **API Service (Express & Node.js)**: Exposes a `/orders` HTTP endpoint to create new orders. Validates requests and persists the pending order to a MySQL database. It then acts as an event producer, publishing an `OrderCreated` event to RabbitMQ.
- **Message Broker (RabbitMQ)**: Routes events between services. Configured with a main exchange/queue (`order_events_exchange`, `order_processing_queue`) and a Dead-Letter Exchange/Queue setup (`order_dlx`, `order_dlq`) to capture unprocessable messages.
- **Consumer Service (Express & Node.js)**: Subscribes to `OrderCreated` events from RabbitMQ. Simulates order processing and updates the status to `PROCESSED` in the MySQL database. It implements idempotent processing logic so duplicate events are handled safely, along with a retry mechanism before sending failing messages to the DLQ.
- **Database (MySQL)**: Stores order records (id, product, customer, quantity, status).
- **Containerization (Docker Compose)**: Orchestrates all services, ensuring they start in the correct order with appropriate health checks.

## Setup and Installation

### Prerequisites
- Docker and Docker Compose installed on your system.

### Steps
1. Clone this repository and navigate to the root directory `my-order-system/`.
2. Copy the example environment variables file:
   ```bash
   cp .env.example .env
   ```
3. Start the services using Docker Compose:
   ```bash
   docker-compose up -d --build
   ```
   This command builds the API and Consumer containers, pulls MySQL and RabbitMQ images, and starts everything in the correct order. The API service will be available once the database and RabbitMQ pass health checks.

4. To stop the services:
   ```bash
   docker-compose down
   ```

## Services & Ports
- API Service: `http://localhost:8080`
- Consumer Healthcheck: `http://localhost:8081`
- MySQL: mapped to host port `3306`
- RabbitMQ Management UI: `http://localhost:15672` (User/Pass: `guest` / `guest`)

## API Documentation

### Create Order

- **Endpoint**: `POST /orders`
- **Description**: Creates a new order and publishes an `OrderCreated` event.

**Request Body Example:**
```json
{
  "productId": "prod-123",
  "quantity": 2,
  "customerId": "cust-abc"
}
```

**Response (201 Created) Example:**
```json
{
  "orderId": "uuid-123",
  "productId": "prod-123",
  "quantity": 2,
  "customerId": "cust-abc",
  "status": "PENDING",
  "createdAt": "2023-10-27T10:00:00Z"
}
```

### Health Check

- **Endpoint**: `GET /health` (Both API and Consumer)
- **Description**: Health check endpoint for the service.

**Response (200 OK) Example:**
```json
{
  "status": "UP",
  "service": "order-api" // or order-consumer
}
```

## Running Tests

Unit tests are written using Jest and Supertest. You can run tests inside the containers while the services are running.

### API Tests
```bash
docker-compose exec api-service npm test
```

### Consumer Tests
```bash
docker-compose exec consumer-service npm test
```

## Error Handling & Resilience
- **Input Validation**: The API validates all inputs and returns a `400 Bad Request` if payload conditions are not met.
- **Idempotency**: The consumer uses the database to check if an event is already processed based on `orderId`. This ensures safe retries.
- **Retries & DLQ**: The consumer automatically retries failing requests up to a maximum limit (with basic manual backoff). If a message exceeds the retry limits, it is rejected and pushed automatically into the RabbitMQ Dead-Letter Queue (`order_dlq`) for manual inspection.
