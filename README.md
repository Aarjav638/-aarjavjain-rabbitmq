# @aarjavjain/rabbitmq

A lightweight TypeScript wrapper built on top of `amqplib` for RabbitMQ communication in Node.js microservices.

This package helps create a **singleton RabbitMQ client per microservice** with clean APIs for:

- Connecting to RabbitMQ
- Queue creation
- Exchange creation
- Publishing queue messages
- Publishing events
- Consuming queue messages
- Consuming events
- Consumer cancellation
- Graceful disconnects
- Health checks
- TypeScript support

---

# Features

- Built on top of `amqplib`
- Singleton-friendly architecture
- Safe shared connection initialization
- Queue auto assertion
- Exchange auto assertion
- Generic typed publish / consume methods
- Queue + Event driven messaging support
- Prefetch support
- Consumer cancel support
- Connection health check
- Clean class-based API
- Works well in Node.js microservices

---

# Installation

```bash
npm install @aarjavjain/rabbitmq
```

---

# Requirements

- Node.js 18+
- RabbitMQ Server running

Install RabbitMQ locally using Docker:

```bash
docker run -d --hostname rabbit --name rabbitmq \
-p 5672:5672 -p 15672:15672 rabbitmq:management
```

RabbitMQ Dashboard:

```txt
http://localhost:15672
```

Default Credentials:

```txt
Username: guest
Password: guest
```

---

# Quick Start

## Create Client

```ts
import RabbitMQ from "@aarjavjain/rabbitmq";

export const rabbitClient = new RabbitMQ({
  config: {
    hostname: "localhost",
    username: "guest",
    password: "guest",
    port: 5672,
  },
  serviceName: "Post Service",
  queues: ["media"],
  exchanges: ["domain.events"],
});
```

---

# Connect

```ts
await rabbitClient.connect();
```

---

# Connect With Options

```ts
await rabbitClient.connect({
  exchangeType: "topic",
  prefetch: 1,
});
```

---

# Queue Messaging

## Publish Message

```ts
await rabbitClient.publishMessage("media", {
  postId: 101,
  imageUrl: "example.jpg",
});
```

## Consume Message

```ts
const consumerTag = await rabbitClient.consumeMessage<{
  postId: number;
  imageUrl: string;
}>("media", async (data) => {
  console.log(data.postId);
  console.log(data.imageUrl);
});
```

---

# Event Messaging

## Publish Event

```ts
await rabbitClient.publishEvent("domain.events", "post.created", {
  postId: 101,
  title: "Hello World",
});
```

## Consume Event

```ts
const consumerTag = await rabbitClient.consumeEvent<{
  postId: number;
  title: string;
}>("search.queue", "domain.events", "post.created", async (data) => {
  console.log(data.title);
});
```

---

# Cancel Consumer

```ts
await rabbitClient.cancelConsumer(consumerTag);
```

---

# Disconnect

```ts
await rabbitClient.disconnect();
```

---

# Health Check

```ts
rabbitClient.isConnected();
```

Returns:

```txt
true / false
```

---

# API Reference

# Constructor

```ts
new RabbitMQ({
  config,
  serviceName?,
  queues?,
  exchanges?
});
```

---

## Constructor Options

| Field       | Type                      | Required | Description                             |
| ----------- | ------------------------- | -------- | --------------------------------------- |
| config      | string \| Options.Connect | Yes      | RabbitMQ URL or config object           |
| serviceName | string                    | No       | Used in logs                            |
| queues      | string[]                  | No       | Queues to auto-create during connect    |
| exchanges   | string[]                  | No       | Exchanges to auto-create during connect |

---

# Methods

## connect()

Connects to RabbitMQ and creates a channel.

```ts
await rabbitClient.connect();
```

### With Options

```ts
await rabbitClient.connect({
  assertOptions: { durable: true },
  exchangeType: "topic",
  exchangeAssertOptions: { durable: true },
  prefetch: 1,
});
```

### Exchange Types

- `direct` → Exact routing key match
- `topic` → Wildcard routing
- `headers` → Header-based routing
- `fanout` → Broadcast to all queues

---

## publishMessage()

Publishes a message to a queue.

```ts
await rabbitClient.publishMessage("queue", payload);
```

Returns:

```txt
true / false
```

---

## consumeMessage()

Starts consuming messages from a queue.

```ts
const consumerTag = await rabbitClient.consumeMessage(
  "queue",
  async (msg) => {},
);
```

Returns:

```txt
consumerTag | false
```

---

## publishEvent()

Publishes an event to an exchange using routing key.

```ts
await rabbitClient.publishEvent("domain.events", "user.created", payload);
```

Returns:

```txt
true / false
```

---

## consumeEvent()

Consumes events from an exchange.

```ts
const consumerTag = await rabbitClient.consumeEvent(
  "email.queue",
  "domain.events",
  "user.created",
  async (msg) => {},
);
```

Returns:

```txt
consumerTag | false
```

---

## cancelConsumer()

Stops an active consumer.

```ts
await rabbitClient.cancelConsumer(consumerTag);
```

---

## disconnect()

Gracefully closes channel and connection.

```ts
await rabbitClient.disconnect();
```

---

## isConnected()

Checks whether connection and channel are active.

```ts
rabbitClient.isConnected();
```

Returns:

```txt
true / false
```

---

# Example Microservice Structure

```txt
AUTH_SERVICE
POST_SERVICE
MEDIA_SERVICE
SEARCH_SERVICE
NOTIFICATION_SERVICE
```

Each service can create its own singleton instance:

```ts
export const rabbitClient = new RabbitMQ(...);
```

---

# Example with Environment Variables

```ts
import RabbitMQ from "@aarjavjain/rabbitmq";

export const rabbitClient = new RabbitMQ({
  config: {
    hostname: process.env.RABBIT_HOST,
    username: process.env.RABBIT_USER,
    password: process.env.RABBIT_PASS,
    port: Number(process.env.RABBIT_PORT),
  },
  serviceName: "Auth Service",
});
```

---

# Best Practices

- Create one RabbitMQ instance per microservice
- Connect during service startup
- Disconnect on graceful shutdown
- Use queues for commands / jobs
- Use exchanges for events
- Keep queue names consistent
- Use prefetch for workers
- Use durable queues in production

---

# Example Use Cases

- Send emails asynchronously
- Process media uploads
- Notification jobs
- Background workers
- Service-to-service communication
- Event-driven microservices

---

# Planned Improvements

- Retry queues
- Dead letter queues (DLQ)
- Auto reconnect
- Delayed messages
- Confirm channels
- Metrics support
- Structured logging
- Schema validation hooks

---

# Author

**Aarjav Jain**

---

# License

ISC
