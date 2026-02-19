# 🔥 Core NATS — Setup, Architecture & Code Walkthrough

> Fire-and-forget messaging with the Pizza Shop 🍕

---

## Table of Contents

- [Overview](#overview)
- [Architecture Diagram](#architecture-diagram)
- [How Core NATS Works](#how-core-nats-works)
- [Setup & Prerequisites](#setup--prerequisites)
- [Code Walkthrough](#code-walkthrough)
  - [1. Kitchen (Subscriber)](#1-kitchen-subscriber---kitchenjs)
  - [2. Front Desk (Publisher)](#2-front-desk-publisher---front_deskjs)
  - [3. Driver (Wildcard Subscriber)](#3-driver-wildcard-subscriber---driverjs)
- [Running the Demo](#running-the-demo)
- [Subject Hierarchy & Wildcards](#subject-hierarchy--wildcards)
- [Message Flow Diagram](#message-flow-diagram)
- [Key Concepts](#key-concepts)
- [Limitations of Core NATS](#limitations-of-core-nats)

---

## Overview

**Core NATS** is the foundational pub/sub messaging layer. It provides:

- ⚡ **Ultra-fast** message delivery (microsecond latency)
- 🔥 **Fire-and-forget** semantics — publisher sends and moves on
- 📡 **Fan-out** — one message can reach multiple subscribers
- 🃏 **Wildcards** — subscribe to patterns like `orders.>`

**BUT** — Core NATS has a critical limitation: **no persistence**. If no subscriber is online when a message is published, **that message is lost forever**. Think of it as shouting in an empty room.

---

## Architecture Diagram

```
                              NATS Server (localhost:4222)
                            ┌───────────────────────────────┐
                            │                               │
   ┌──────────────┐         │    Subject: "orders.new"      │         ┌──────────────┐
   │  front_desk  │─publish─►├───────────────────────────────┤─deliver─►│   kitchen    │
   │   .js        │         │                               │         │    .js       │
   │ (Publisher)  │         │    Subject Routing Engine      │         │ (Subscriber) │
   └──────────────┘         │                               │         └──────────────┘
                            │   "orders.new" matches:       │
                            │    ✓ "orders.new" (exact)     │         ┌──────────────┐
                            │    ✓ "orders.>" (wildcard)    │─deliver─►│   driver     │
                            │                               │         │    .js       │
                            │                               │         │ (Wildcard    │
                            └───────────────────────────────┘         │  Subscriber) │
                                                                      └──────────────┘
```

---

## How Core NATS Works

### The Lifecycle of a Message

```
Step 1: Subscriber connects and says "I want messages on 'orders.new'"
        ──► nc.subscribe("orders.new")

Step 2: Publisher connects and sends a message to "orders.new"
        ──► nc.publish("orders.new", data)

Step 3: NATS server receives the message and checks its routing table
        ──► "Who is subscribed to 'orders.new'?"

Step 4: NATS pushes the message to ALL matching subscribers
        ──► kitchen.js gets it (exact match)
        ──► driver.js gets it  (wildcard match: orders.>)

Step 5: Done. No acknowledgment. No storage. No replay.
        ──► The message existed in transit only.
```

### Important: Order Matters!

```
Timeline:
─────────────────────────────────────────────────────
t=0   kitchen.js subscribes to "orders.new"       ✅ Online
t=1   front_desk.js publishes "Pepperoni Pizza"    ✅ Delivered to kitchen
t=2   kitchen.js crashes                           ❌ Offline
t=3   front_desk.js publishes "BBQ Chicken Pizza"  ❌ LOST! No one listening
t=4   kitchen.js comes back online                 😢 Never gets the BBQ order
─────────────────────────────────────────────────────
```

**This is why JetStream exists** — to solve this exact problem (see [03-jetstream.md](./03-jetstream.md)).

---

## Setup & Prerequisites

### 1. Install Dependencies

```bash
npm install nats
```

### 2. Start NATS Server (Docker)

```bash
docker run -d --name nats-main -p 4222:4222 nats:latest
```

> **Note:** For Core NATS, you don't need the `--js` flag. JetStream is not required.

### 3. Verify Connection

```bash
docker logs nats-main
```

You should see:

```
[1] ... Server is ready
[1] ... Listening for client connections on 0.0.0.0:4222
```

---

## Code Walkthrough

### Files

```
core-nats/
├── kitchen.js        # Subscriber — listens on "orders.new"
├── front_desk.js     # Publisher — publishes to "orders.new"
└── driver.js         # Wildcard Subscriber — listens on "orders.>"
```

---

### 1. Kitchen (Subscriber) — `kitchen.js`

The kitchen is a **subscriber** that listens for new orders.

```javascript
// kitchen.js
const { connect, StringCodec } = require("nats");

async function run() {
  // 1. Connect to the NATS Server
  const nc = await connect({ servers: "localhost:4222" });
  console.log("👨‍🍳 Kitchen is open! Waiting for orders...");

  // 2. Create a Codec (NATS sends raw bytes, we need to turn them to text)
  const sc = StringCodec();

  // 3. Subscribe to the subject "orders.new"
  const subscription = nc.subscribe("orders.new");

  // 4. Create a loop that stays open forever, processing messages as they arrive
  for await (const msg of subscription) {
    // Decode the binary data to a string
    const orderData = sc.decode(msg.data);

    console.log(`🔔 NEW ORDER RECEIVED: Cooking [ ${orderData} ]`);
    console.log("   --- (Chef is busy...) ---");
  }
}

run();
```

#### Line-by-Line Breakdown

| Line(s)                                  | What It Does                                                                                                                      |
| ---------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------- |
| `connect({ servers: "localhost:4222" })` | Opens a TCP connection to the NATS server on port 4222                                                                            |
| `StringCodec()`                          | Creates a utility to convert between JavaScript strings and binary bytes. NATS only sends/receives raw bytes (`Uint8Array`).      |
| `nc.subscribe("orders.new")`             | Tells NATS: "Send me every message published to `orders.new`". Returns an async iterable.                                         |
| `for await (const msg of subscription)`  | An **infinite loop** that blocks waiting for the next message. Each `msg` contains `.data` (bytes), `.subject` (topic name), etc. |
| `sc.decode(msg.data)`                    | Converts the raw bytes back into a readable string.                                                                               |

#### Flow

```
kitchen.js starts
    │
    ▼
Connect to NATS ──► Subscribe to "orders.new" ──► Wait...
                                                     │
                                          Message arrives!
                                                     │
                                                     ▼
                                             Decode + Print
                                                     │
                                                     ▼
                                              Wait for next...
                                              (loops forever)
```

---

### 2. Front Desk (Publisher) — `front_desk.js`

The front desk takes a customer's order and **publishes** it.

```javascript
// front_desk.js
const { connect, StringCodec } = require("nats");

async function run() {
  // 1. Connect
  const nc = await connect({ servers: "localhost:4222" });
  const sc = StringCodec();

  // 2. Define the payload (The Pizza)
  const food = "Large Pepperoni with Extra Cheese";

  // 3. Publish the message to the subject "orders.new"
  console.log(`📝 Front Desk: Sending order for ${food}...`);
  nc.publish("orders.new", sc.encode(food));

  // 4. Close connection (flush ensures the message leaves before we quit)
  await nc.drain();
}

run();
```

#### Line-by-Line Breakdown

| Line(s)                                     | What It Does                                                                                                                                                       |
| ------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `nc.publish("orders.new", sc.encode(food))` | Sends the encoded string `"Large Pepperoni with Extra Cheese"` to the subject `orders.new`. This is **fire-and-forget** — no confirmation that anyone received it. |
| `sc.encode(food)`                           | Converts the string to binary bytes for transmission.                                                                                                              |
| `await nc.drain()`                          | Flushes all pending outgoing messages and then cleanly closes the connection. Without this, the process might exit before the message is actually sent.            |

#### Flow

```
front_desk.js starts
    │
    ▼
Connect to NATS
    │
    ▼
Publish "Large Pepperoni with Extra Cheese"
   to subject "orders.new"
    │
    ▼
Drain (flush + close)
    │
    ▼
Process exits
```

---

### 3. Driver (Wildcard Subscriber) — `driver.js`

The driver wants to hear about **ALL** order-related events.

```javascript
// driver.js
const { connect, StringCodec } = require("nats");

async function run() {
  const nc = await connect({ servers: "localhost:4222" });
  const sc = StringCodec();

  console.log("🚗 Driver is waiting in the parking lot...");

  // NOTICE: Using a Wildcard ">"
  // The driver wants to know about orders.new, orders.cancelled, orders.ready... everything!
  const sub = nc.subscribe("orders.>");

  for await (const msg of sub) {
    const data = sc.decode(msg.data);
    // msg.subject tells us WHICH channel the message came from
    console.log(`🚗 Driver heard event on [${msg.subject}]: ${data}`);
  }
}

run();
```

#### The Wildcard `>`

The `>` wildcard matches **one or more** tokens at the end of a subject:

```
Subscription: "orders.>"

✅ Matches:
   orders.new                    → "new" is 1 token
   orders.cancelled              → "cancelled" is 1 token
   orders.ready                  → "ready" is 1 token
   orders.ready.pickup           → "ready.pickup" is 2 tokens (still matches!)
   orders.ready.delivery.zone3   → 3 tokens (still matches!)

❌ Does NOT match:
   payments.new                  → Doesn't start with "orders."
   orders                        → No token after "orders." (> needs at least 1)
```

---

## Running the Demo

Open **3 separate terminal windows**:

### Terminal 1 — Start the Kitchen (Subscriber)

```bash
node core-nats/kitchen.js
# Output: 👨‍🍳 Kitchen is open! Waiting for orders...
```

### Terminal 2 — Start the Driver (Wildcard Subscriber)

```bash
node core-nats/driver.js
# Output: 🚗 Driver is waiting in the parking lot...
```

### Terminal 3 — Place an Order (Publisher)

```bash
node core-nats/front_desk.js
# Output: 📝 Front Desk: Sending order for Large Pepperoni with Extra Cheese...
```

### Expected Results

**Terminal 1 (Kitchen):**

```
👨‍🍳 Kitchen is open! Waiting for orders...
🔔 NEW ORDER RECEIVED: Cooking [ Large Pepperoni with Extra Cheese ]
   --- (Chef is busy...) ---
```

**Terminal 2 (Driver):**

```
🚗 Driver is waiting in the parking lot...
🚗 Driver heard event on [orders.new]: Large Pepperoni with Extra Cheese
```

**Terminal 3 (Front Desk):**

```
📝 Front Desk: Sending order for Large Pepperoni with Extra Cheese...
(process exits)
```

---

## Subject Hierarchy & Wildcards

NATS uses a **dot-separated** subject hierarchy:

```
orders.new
orders.cancelled
orders.ready.pickup
orders.ready.delivery
payments.received
payments.refunded
```

### Wildcard Types

| Wildcard          | Symbol | Matches                              | Example                                                       |
| ----------------- | ------ | ------------------------------------ | ------------------------------------------------------------- |
| **Full Wildcard** | `>`    | One or more tokens (at the end only) | `orders.>` matches `orders.new`, `orders.ready.pickup`        |
| **Single Token**  | `*`    | Exactly one token                    | `orders.*` matches `orders.new` but NOT `orders.ready.pickup` |

### Examples

```
Subject: "orders.*"
  ✅ orders.new
  ✅ orders.cancelled
  ❌ orders.ready.pickup     (2 tokens after "orders.")

Subject: "orders.>"
  ✅ orders.new
  ✅ orders.cancelled
  ✅ orders.ready.pickup     (matches 1+ tokens)

Subject: "*.new"
  ✅ orders.new
  ✅ payments.new
  ❌ orders.food.new         (2 tokens before ".new")
```

---

## Message Flow Diagram

```
┌───────────────┐
│  front_desk   │
│  (Publisher)   │
└───────┬───────┘
        │
        │  nc.publish("orders.new", "Large Pepperoni...")
        │
        ▼
┌───────────────────────────────────────────────────┐
│                    NATS Server                     │
│                                                   │
│  Routing Table:                                   │
│  ┌─────────────────┬────────────────────────┐     │
│  │ Subject Pattern  │ Subscribers            │     │
│  ├─────────────────┼────────────────────────┤     │
│  │ orders.new      │ kitchen.js             │     │
│  │ orders.>        │ driver.js              │     │
│  └─────────────────┴────────────────────────┘     │
│                                                   │
│  Message on "orders.new" →                        │
│    ✓ Exact match: kitchen.js  → DELIVER           │
│    ✓ Wildcard match: driver.js → DELIVER          │
└──────────┬─────────────────────────┬──────────────┘
           │                         │
           ▼                         ▼
   ┌──────────────┐          ┌──────────────┐
   │   kitchen    │          │    driver     │
   │ (Subscriber) │          │ (Wildcard)    │
   └──────────────┘          └──────────────┘
```

---

## Key Concepts

### 1. StringCodec — Why Do We Need It?

NATS transmits **raw bytes** (`Uint8Array`), not strings. The `StringCodec` is a convenience wrapper:

```javascript
const sc = StringCodec();

// String → Bytes (for publishing)
const bytes = sc.encode("Hello"); // Uint8Array [72, 101, 108, 108, 111]

// Bytes → String (for receiving)
const text = sc.decode(bytes); // "Hello"
```

### 2. Drain vs Close

| Method       | Behavior                                                                                                               |
| ------------ | ---------------------------------------------------------------------------------------------------------------------- |
| `nc.close()` | Immediately closes. Pending messages **may be lost**.                                                                  |
| `nc.drain()` | Flushes all pending outbound messages, waits for in-flight messages to complete, THEN closes. **Always prefer drain.** |

### 3. The `for await` Loop

```javascript
for await (const msg of subscription) {
  // This is an AsyncIterator
  // It blocks here until a new message arrives
  // It loops forever until the subscription is unsubscribed or connection closes
}
```

This is how Node.js handles streaming data — the loop **suspends** (without blocking the event loop) until a new message arrives, then processes it and suspends again.

---

## Limitations of Core NATS

| Limitation                 | Description                                                                            |
| -------------------------- | -------------------------------------------------------------------------------------- |
| **No Persistence**         | Messages exist only in transit. If no subscriber is listening, the message disappears. |
| **No Replay**              | You can't "go back" and read old messages.                                             |
| **No Acknowledgments**     | The publisher has no way to know if anyone received the message.                       |
| **No Guaranteed Delivery** | At-most-once delivery. Messages can be lost.                                           |
| **No Consumer Tracking**   | NATS doesn't remember what you've already processed.                                   |

**All of these are solved by JetStream** → [03-jetstream.md](./03-jetstream.md)
