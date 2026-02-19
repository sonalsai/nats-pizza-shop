# 📬 What is NATS & Pub/Sub?

> A beginner-friendly guide using our **Pizza Shop** analogy 🍕

---

## Table of Contents

- [The Problem: Why Do We Need a Message System?](#the-problem-why-do-we-need-a-message-system)
- [What is NATS?](#what-is-nats)
- [What is Pub/Sub?](#what-is-pubsub)
- [Pizza Shop Analogy](#pizza-shop-analogy)
- [Key Terminology](#key-terminology)
- [NATS vs Other Message Brokers](#nats-vs-other-message-brokers)
- [When to Use NATS](#when-to-use-nats)

---

## The Problem: Why Do We Need a Message System?

Imagine you have multiple services (microservices) that need to talk to each other:

```
┌──────────┐          ┌──────────┐
│ Service A │ ──────► │ Service B │
└──────────┘          └──────────┘
      │
      └──────────────► ┌──────────┐
                       │ Service C │
                       └──────────┘
```

**Problems with direct communication:**

- **Tight Coupling** — Service A needs to know the address of B and C
- **Failure Cascade** — If B is down, A's request fails
- **Scaling Issues** — Adding Service D means modifying A's code
- **Synchronous Blocking** — A waits for B to respond before doing anything else

**Solution: Put a message broker in the middle!**

```
┌──────────┐          ┌────────────┐          ┌──────────┐
│ Service A │ ──────► │    NATS     │ ──────► │ Service B │
└──────────┘          │   Server    │          └──────────┘
                      │  (Broker)   │
                      │             │ ──────► ┌──────────┐
                      └────────────┘          │ Service C │
                                              └──────────┘
```

Now Service A just sends a message to NATS. It doesn't care who's listening.

---

## What is NATS?

**NATS** (Neural Autonomic Transport System) is an **open-source, high-performance messaging system**. Think of it as a **post office for your applications**.

### Key Characteristics

| Feature                       | Description                                                    |
| ----------------------------- | -------------------------------------------------------------- |
| **Lightweight**               | Single binary, ~15MB. No JVM, no heavy dependencies            |
| **Blazing Fast**              | Can handle **millions of messages per second**                 |
| **Simple**                    | The API is tiny — `publish`, `subscribe`, `request/reply`      |
| **Polyglot**                  | Client libraries for Go, Node.js, Python, Java, Rust, C#, etc. |
| **Cloud Native**              | Built for Kubernetes, Docker, and microservice architectures   |
| **At Most Once (Core)**       | Core NATS delivers messages with "fire and forget" semantics   |
| **At Least Once (JetStream)** | JetStream adds persistence, replay, and guaranteed delivery    |

### NATS Architecture (High Level)

```
     Publishers                    NATS Server                   Subscribers
  ┌──────────────┐            ┌──────────────────┐           ┌──────────────┐
  │ front_desk.js│── publish ─►│                  │── push ──►│  kitchen.js  │
  │              │            │   nats-server     │           │  (orders.new)│
  └──────────────┘            │   (port 4222)     │           └──────────────┘
                              │                   │
                              │   Subject-based   │           ┌──────────────┐
                              │   Routing         │── push ──►│  driver.js   │
                              │                   │           │  (orders.>)  │
                              └──────────────────┘           └──────────────┘
```

---

## What is Pub/Sub?

**Pub/Sub** stands for **Publish / Subscribe**. It's a messaging pattern where:

- **Publishers** send messages to a **subject** (a named channel/topic)
- **Subscribers** listen on a **subject** and receive matching messages
- Publishers and Subscribers **don't know about each other** — they only know about subjects

### How It Works

```
    Publisher                    Subject                     Subscribers
  ┌──────────┐              ┌─────────────┐             ┌──────────────┐
  │          │── message ──►│ "orders.new" │── copy 1 ──►│ Subscriber A │
  │ Sender   │              │             │             └──────────────┘
  │          │              │             │── copy 2 ──►┌──────────────┐
  └──────────┘              └─────────────┘             │ Subscriber B │
                                                        └──────────────┘
```

### Key Properties of Pub/Sub

1. **Decoupled** — Publisher doesn't know (or care) who is subscribed
2. **Fan-out** — One message can be delivered to **many** subscribers
3. **Subject-based routing** — Messages are routed by topic name, not by recipient address
4. **Asynchronous** — Publisher sends and moves on; doesn't wait for a reply

---

## Pizza Shop Analogy

Our entire project uses a **Pizza Shop** to explain NATS:

| Real World (Pizza Shop)                | NATS Equivalent                                    |
| -------------------------------------- | -------------------------------------------------- |
| 🏪 The Pizza Shop                      | NATS Server (`nats-server`)                        |
| 📝 Front Desk takes an order           | **Publisher** (`front_desk.js`)                    |
| 📋 The order slip                      | **Message** (the data payload)                     |
| 🔖 "Orders - New" ticket rail          | **Subject** (`orders.new`)                         |
| 👨‍🍳 Kitchen reads the order             | **Subscriber** (`kitchen.js`)                      |
| 🚗 Driver listens for ALL order events | **Wildcard Subscriber** (`driver.js` → `orders.>`) |

### The Flow

```
Customer walks in
       │
       ▼
┌─────────────┐     nc.publish("orders.new", data)     ┌─────────────┐
│  Front Desk  │ ──────────────────────────────────────► │   Kitchen    │
│  (Publisher)  │           NATS Server                  │ (Subscriber) │
└─────────────┘          routes message               └─────────────┘
                               │
                               │  (wildcard match: orders.>)
                               ▼
                        ┌─────────────┐
                        │   Driver     │
                        │ (Subscriber) │
                        └─────────────┘
```

---

## Key Terminology

| Term               | Definition                                                                                                                |
| ------------------ | ------------------------------------------------------------------------------------------------------------------------- |
| **Subject**        | A named channel/topic (e.g., `orders.new`). Messages are published TO and subscribed FROM subjects.                       |
| **Publish**        | Sending a message to a subject. Fire-and-forget in Core NATS.                                                             |
| **Subscribe**      | Registering interest in a subject. You'll receive all future messages on that subject.                                    |
| **Message**        | The data payload sent through NATS. NATS treats it as raw bytes.                                                          |
| **StringCodec**    | A helper to encode/decode between strings and bytes (since NATS works with binary data).                                  |
| **Wildcard (`>`)** | Matches one or more tokens in a subject. `orders.>` matches `orders.new`, `orders.cancelled`, `orders.ready.pickup`, etc. |
| **Wildcard (`*`)** | Matches exactly **one** token. `orders.*` matches `orders.new` but NOT `orders.ready.pickup`.                             |
| **Drain**          | Gracefully closes a connection — flushes all pending messages before disconnecting.                                       |
| **Core NATS**      | The basic pub/sub system. Fast but ephemeral — if no one is listening, the message is lost.                               |
| **JetStream**      | An add-on layer that provides persistence, replay, and guaranteed delivery on top of Core NATS.                           |

---

## NATS vs Other Message Brokers

| Feature         | NATS                                     | RabbitMQ             | Apache Kafka              |
| --------------- | ---------------------------------------- | -------------------- | ------------------------- |
| **Complexity**  | Very Simple                              | Moderate             | Complex                   |
| **Speed**       | ⚡ Extremely Fast                        | Fast                 | Fast (batched)            |
| **Persistence** | Optional (JetStream)                     | Yes (Queues)         | Yes (Log-based)           |
| **Protocol**    | Text-based (simple)                      | AMQP (complex)       | Binary (complex)          |
| **Setup**       | Single binary, zero config               | Needs Erlang runtime | Needs Zookeeper/KRaft     |
| **Use Case**    | Microservices, IoT, Edge                 | Enterprise messaging | Event streaming, Big Data |
| **Delivery**    | At-most-once (core) / At-least-once (JS) | At-least-once        | At-least-once             |
| **Binary Size** | ~15 MB                                   | ~100+ MB             | ~500+ MB (with JVM)       |

---

## When to Use NATS

✅ **Good fit:**

- Microservice-to-microservice communication
- Real-time notifications and event-driven architectures
- IoT / Edge computing (lightweight)
- Request/Reply patterns (RPC-style)
- When you need something simple that "just works"

❌ **Not ideal for:**

- Complex routing rules (use RabbitMQ)
- Massive log/event streaming with long retention (use Kafka)
- Transactional messaging with complex workflows

---

## Project Setup

### Prerequisites

- **Node.js** (v16+)
- **NATS Server** (via Docker or native install)
- **npm** package: `nats`

### Running NATS Server via Docker

```bash
# Core NATS (no persistence)
docker run -d --name nats-main -p 4222:4222 nats:latest

# With JetStream enabled (persistence + guaranteed delivery)
docker run -d --name nats-main -p 4222:4222 nats:latest --js
```

### Installing Dependencies

```bash
npm install nats
```

---

## Project Folder Structure

```
nats-pizza-shop/
├── core-nats/                  # Core NATS examples (fire-and-forget)
│   ├── front_desk.js           # Publisher — sends an order
│   ├── kitchen.js              # Subscriber — receives orders on "orders.new"
│   └── driver.js               # Wildcard Subscriber — listens to "orders.>"
│
├── jetstream/                  # JetStream examples (persistent + guaranteed)
│   ├── setup_stream.js         # Admin — creates the PIZZA_SHOP stream
│   ├── js_front_desk.js        # JetStream Publisher — publishes with ack
│   └── js_kitchen.js           # JetStream Consumer — processes with ack
│
├── docs/                       # Documentation
│   ├── 01-what-is-nats.md      # This file — What is NATS & Pub/Sub
│   ├── 02-core-nats.md         # Core NATS setup & architecture
│   └── 03-jetstream.md         # JetStream setup & architecture
│
├── package.json
├── .gitignore
└── README.md
```

---

## Next Steps

- 📖 [**02 - Core NATS Setup & Architecture**](./02-core-nats.md) — Dive into the code
- 📖 [**03 - JetStream Setup & Architecture**](./03-jetstream.md) — Persistence & guaranteed delivery
