# ⚡ JetStream — Persistent Messaging, Setup & Code Walkthrough

> Guaranteed delivery, message replay, and durable consumers with the Pizza Shop 🍕

---

## Table of Contents

- [Overview](#overview)
- [Core NATS vs JetStream](#core-nats-vs-jetstream)
- [Architecture Diagram](#architecture-diagram)
- [Key Concepts](#key-concepts)
  - [Streams](#streams)
  - [Consumers](#consumers)
  - [Acknowledgments (Acks)](#acknowledgments-acks)
- [Setup & Prerequisites](#setup--prerequisites)
- [Code Walkthrough](#code-walkthrough)
  - [1. Setup Stream (Admin)](#1-setup-stream-admin---setup_streamjs)
  - [2. JetStream Front Desk (Publisher)](#2-jetstream-front-desk-publisher---js_front_deskjs)
  - [3. JetStream Kitchen (Consumer)](#3-jetstream-kitchen-consumer---js_kitchenjs)
- [Running the Demo](#running-the-demo)
- [Message Lifecycle with Acks](#message-lifecycle-with-acks)
- [Consumer Deep Dive](#consumer-deep-dive)
- [Error Scenarios & Recovery](#error-scenarios--recovery)
- [Common Errors & Fixes](#common-errors--fixes)

---

## Overview

**JetStream** is NATS' built-in **persistence layer**. It sits on top of Core NATS and adds:

| Feature                  | Core NATS                   | JetStream                       |
| ------------------------ | --------------------------- | ------------------------------- |
| Message Storage          | ❌ None (in-memory transit) | ✅ Disk or Memory               |
| Message Replay           | ❌ No                       | ✅ Yes — read old messages      |
| Delivery Guarantee       | At-most-once                | At-least-once                   |
| Publisher Acknowledgment | ❌ No                       | ✅ Server confirms storage      |
| Consumer Tracking        | ❌ No                       | ✅ Tracks per-consumer position |
| Durable Consumers        | ❌ No                       | ✅ Survives restarts            |
| Message Deduplication    | ❌ No                       | ✅ Built-in                     |

### Pizza Shop Analogy

| Core NATS                                                          | JetStream                                                                             |
| ------------------------------------------------------------------ | ------------------------------------------------------------------------------------- |
| 📢 Shouting orders across the kitchen — if no one hears, it's gone | 📒 Writing orders in a ledger book — even if the chef is on break, the order is saved |
| No receipt for the customer                                        | ✅ Customer gets a receipt number (sequence #)                                        |
| Chef can't check past orders                                       | ✅ Chef can flip back through the ledger                                              |
| If chef crashes, order is lost                                     | ✅ Order stays in the ledger, gets re-assigned                                        |

---

## Core NATS vs JetStream

```
                    Core NATS                              JetStream
              ┌──────────────────┐                  ┌──────────────────────┐
              │                  │                  │                      │
  Publisher──►│  NATS Server     │──►Subscriber     │   NATS Server        │
              │                  │                  │   ┌────────────────┐ │
              │  (pass-through)  │                  │   │  STREAM        │ │
              │                  │                  │   │  ┌──┬──┬──┬──┐│ │
              └──────────────────┘                  │   │  │m1│m2│m3│m4││ │──►Consumer
                                                    │   │  └──┴──┴──┴──┘│ │
              If no subscriber:                     │   │  (stored on   │ │
              MESSAGE IS LOST ❌                    │   │   disk/memory) │ │
                                                    │   └────────────────┘ │
                                                    └──────────────────────┘

                                                    If no consumer online:
                                                    MESSAGE IS SAVED ✅
                                                    (delivered when consumer connects)
```

---

## Architecture Diagram

```
                            NATS Server (with JetStream enabled)
                          ┌─────────────────────────────────────────────┐
                          │                                             │
 ┌──────────────┐         │  ┌─────────────────────────────────────┐   │
 │ js_front_desk│─publish─►│  │  STREAM: "PIZZA_SHOP"              │   │
 │   .js        │         │  │  Subjects: ["orders.>"]             │   │
 │ (Publisher)  │         │  │  Storage: file (disk)               │   │
 └──────────────┘         │  │                                     │   │
       ▲                  │  │  Messages (append-only log):        │   │
       │                  │  │  ┌─────┬─────┬─────┬─────┬─────┐   │   │
   pubAck                 │  │  │ #1  │ #2  │ #3  │ #4  │ ... │   │   │
  (seq: 1)                │  │  │ BBQ │Pep  │Marg │Haw  │     │   │   │
                          │  │  └─────┴─────┴─────┴─────┴─────┘   │   │
                          │  │            ▲                         │   │
                          │  │            │ Consumer reads from here│   │
                          │  │  ┌─────────┴──────────────────┐     │   │
                          │  │  │ CONSUMER: "kitchen_processor"│     │   │
                          │  │  │ Durable: true               │     │   │
                          │  │  │ Ack Policy: explicit        │     │   │
                          │  │  │ Last Acked: #2              │     │   │
                          │  │  │ (Bookmark position 🔖)      │     │   │
                          │  │  └──────────────────────────────┘     │   │
                          │  └─────────────────────────────────────┘   │
                          │                    │                        │
                          └────────────────────┼────────────────────────┘
                                               │
                                               ▼
                                       ┌──────────────┐
                                       │  js_kitchen   │
                                       │    .js        │
                                       │  (Consumer)   │
                                       └──────────────┘
```

---

## Key Concepts

### Streams

A **Stream** is a **named, persistent storage** for messages.

```
Stream: "PIZZA_SHOP"
├── Subjects: ["orders.>"]        ← What messages to capture
├── Storage: "file"               ← Where to store (disk or memory)
└── Messages:
    ├── Seq #1: orders.new → "BBQ Chicken Pizza"
    ├── Seq #2: orders.new → "Pepperoni Pizza"
    ├── Seq #3: orders.cancelled → "Hawaiian Pizza"
    └── Seq #4: orders.new → "Margherita Pizza"
```

**Think of it as:** A ledger book. Every message matching the subjects is appended. It's an **append-only log** — messages are never modified, only added.

### Consumers

A **Consumer** is a **named cursor/bookmark** that tracks which messages a client has processed.

```
Consumer: "kitchen_processor"
├── Stream: "PIZZA_SHOP"          ← Which stream to read from
├── Durable Name: "kitchen_processor"  ← Survives reconnects
├── Ack Policy: "explicit"        ← Must manually acknowledge
└── Position: Last acked = Seq #2
    └── Next delivery: Seq #3
```

**Think of it as:** A bookmark in the ledger. Even if the kitchen shuts down and restarts, NATS remembers where they left off and resumes from there.

### Acknowledgments (Acks)

In JetStream, consumers **must tell the server** they've processed a message:

```
┌──────────┐                    ┌──────────┐
│  NATS    │──── deliver msg ──►│ Consumer │
│  Server  │                    │          │
│          │◄─── m.ack() ──────│          │
│          │                    │          │
│          │  "OK, I'll mark   │          │
│          │   this as done"   │          │
└──────────┘                    └──────────┘
```

**What happens if no ack?**

- NATS waits for a timeout
- Then **redelivers** the message (it assumes the consumer crashed)
- This guarantees **at-least-once** delivery

---

## Setup & Prerequisites

### 1. Install Dependencies

```bash
npm install nats
```

### 2. Start NATS Server with JetStream Enabled

```bash
# The --js flag enables JetStream
docker run -d --name nats-main -p 4222:4222 nats:latest --js
```

> ⚠️ **Important:** Without `--js`, you'll get a `503 No Responders` error when trying to use JetStream APIs.

### 3. Verify JetStream is Enabled

```bash
docker logs nats-main
```

Look for this line:

```
[1] ... JetStream: Max Memory 1.00 GB, Max Store 10.00 GB, Store Directory "/tmp/nats/jetstream"
```

### 4. (Optional) Persist Data Across Container Restarts

```bash
docker run -d --name nats-main \
  -p 4222:4222 \
  -v nats-data:/tmp/nats \
  nats:latest --js
```

The `-v nats-data:/tmp/nats` flag mounts a Docker volume, so stream data survives container restarts.

---

## Code Walkthrough

### Files

```
jetstream/
├── setup_stream.js       # Admin — Creates the PIZZA_SHOP stream
├── js_front_desk.js      # Publisher — Publishes orders with server ack
└── js_kitchen.js         # Consumer — Processes orders with explicit ack
```

---

### 1. Setup Stream (Admin) — `setup_stream.js`

This is a **one-time admin script** that creates the `PIZZA_SHOP` stream.

```javascript
// setup_stream.js
const { connect } = require("nats");

async function createStream() {
  const nc = await connect({ servers: "localhost:4222" });

  // Access the JetStream Manager (the admin tool)
  const jsm = await nc.jetstreamManager();

  console.log("🛠  Creating the stream...");

  // We create a stream named "PIZZA_SHOP"
  // It will store any message sent to "orders.>"
  await jsm.streams.add({
    name: "PIZZA_SHOP",
    subjects: ["orders.>"],
    storage: "file", // Store on disk (so it survives server restarts)
  });

  console.log("✅ Stream 'PIZZA_SHOP' created! It is listening to 'orders.>'");
  await nc.drain();
}

createStream();
```

#### Line-by-Line Breakdown

| Line                     | What It Does                                                                                                             |
| ------------------------ | ------------------------------------------------------------------------------------------------------------------------ |
| `nc.jetstreamManager()`  | Returns the JetStream **admin** interface. Used for creating/deleting/managing streams and consumers.                    |
| `jsm.streams.add({...})` | Creates a new stream with the given configuration. Idempotent — if stream already exists with same config, it's a no-op. |
| `name: "PIZZA_SHOP"`     | The unique name for this stream. Used to reference it later.                                                             |
| `subjects: ["orders.>"]` | Which subjects to capture. `orders.>` means ALL messages starting with `orders.` will be stored.                         |
| `storage: "file"`        | Store messages on disk. Alternative: `"memory"` (faster but lost on restart).                                            |

#### Flow

```
setup_stream.js
    │
    ▼
Connect to NATS
    │
    ▼
Get JetStream Manager (admin API)
    │
    ▼
Create stream "PIZZA_SHOP"
  • subjects: ["orders.>"]
  • storage: "file"
    │
    ▼
NATS Server now intercepts ALL messages
matching "orders.>" and stores them
    │
    ▼
Drain & Exit
```

---

### 2. JetStream Front Desk (Publisher) — `js_front_desk.js`

Publishes an order **through JetStream** — the server confirms it was **stored**.

```javascript
// js_front_desk.js
const { connect, StringCodec } = require("nats");

async function run() {
  const nc = await connect({ servers: "localhost:4222" });
  const sc = StringCodec();

  // 1. Get the JetStream Context
  const js = nc.jetstream();

  const food = "BBQ Chicken Pizza";

  console.log(`📝 Front Desk: Sending order for ${food}...`);

  // 2. Publish using JetStream
  // This returns an acknowledgement that the server SAVED the message
  const pubAck = await js.publish("orders.new", sc.encode(food));

  console.log(`✅ Server confirmed storage. Sequence #: ${pubAck.seq}`);

  await nc.drain();
}

run();
```

#### Key Difference from Core NATS

|                             | Core NATS (`nc.publish`)            | JetStream (`js.publish`)                        |
| --------------------------- | ----------------------------------- | ----------------------------------------------- |
| **Returns**                 | `void` (nothing)                    | `PubAck` (server confirmation)                  |
| **Guarantee**               | None. Fire and forget.              | Message is **stored on disk** before returning. |
| **If stream doesn't exist** | Message goes through (even if lost) | Throws error `503 No Responders`                |
| **Async**                   | Synchronous (just buffers)          | `await` — waits for server to confirm storage   |

#### The `pubAck` Object

```javascript
const pubAck = await js.publish("orders.new", sc.encode(food));

// pubAck contains:
{
  stream: "PIZZA_SHOP",    // Which stream stored it
  seq: 1,                  // Sequence number in the stream
  duplicate: false         // Was this a duplicate?
}
```

#### Flow

```
js_front_desk.js
    │
    ▼
Connect to NATS
    │
    ▼
Get JetStream context (js = nc.jetstream())
    │
    ▼
js.publish("orders.new", "BBQ Chicken Pizza")
    │
    ├──► NATS Server receives message
    ├──► Checks: Does any stream match "orders.new"?
    ├──► YES → PIZZA_SHOP stream captures it
    ├──► Writes to disk (storage: "file")
    ├──► Assigns sequence number (e.g., seq: 1)
    └──► Sends PubAck back to publisher
    │
    ▼
console.log("Sequence #: 1")
    │
    ▼
Drain & Exit
```

---

### 3. JetStream Kitchen (Consumer) — `js_kitchen.js`

This file contains **two approaches**: a simple `run()` and a robust `robustRun()`.

#### The `robustRun()` Function (Recommended)

```javascript
async function robustRun() {
  const nc = await connect({ servers: "localhost:4222" });
  const sc = StringCodec();
  const js = nc.jetstream();
  const jsm = await nc.jetstreamManager();

  // Ensure the consumer exists (The Bookmark)
  // "durable_name" is the key. As long as we use this name, NATS remembers us.
  await jsm.consumers.add("PIZZA_SHOP", {
    durable_name: "kitchen_processor",
    ack_policy: "explicit", // We must say "Ack" manually
  });

  // Get the consumer
  const stream = await js.consumers.get("PIZZA_SHOP", "kitchen_processor");
  const messages = await stream.consume();

  console.log("👨‍🍳 JetStream Kitchen (Resilient) is open...");

  for await (const m of messages) {
    console.log(`🔔 RECEIVED (Seq: ${m.seq}): ${sc.decode(m.data)}`);
    m.ack(); // I have processed this!
  }
}
```

#### Line-by-Line Breakdown

| Line                                                  | What It Does                                                                                                                                          |
| ----------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------- |
| `nc.jetstream()`                                      | Gets the JetStream **client** context (for reading/writing messages).                                                                                 |
| `nc.jetstreamManager()`                               | Gets the JetStream **admin** context (for creating consumers/streams).                                                                                |
| `jsm.consumers.add("PIZZA_SHOP", {...})`              | Creates (or ensures) a durable consumer named `kitchen_processor` on the `PIZZA_SHOP` stream. **Idempotent** — safe to call multiple times.           |
| `durable_name: "kitchen_processor"`                   | The consumer's **identity**. NATS remembers the position (bookmark) by this name. Even after disconnect/reconnect, it resumes from where it left off. |
| `ack_policy: "explicit"`                              | Consumer must explicitly call `m.ack()` to mark a message as processed. If not acked, NATS will **redeliver** after a timeout.                        |
| `js.consumers.get("PIZZA_SHOP", "kitchen_processor")` | Gets a handle to the consumer for reading messages.                                                                                                   |
| `stream.consume()`                                    | Opens a **push-based** subscription. Messages are pushed to the consumer as they arrive (or from the backlog).                                        |
| `m.ack()`                                             | Tells the server: "I've processed message #N. Don't send it to me again."                                                                             |

#### Flow

```
js_kitchen.js (robustRun)
    │
    ▼
Connect to NATS
    │
    ▼
Get JetStream context + JetStream Manager
    │
    ▼
Create/Ensure consumer "kitchen_processor"
  on stream "PIZZA_SHOP"
  with ack_policy: "explicit"
    │
    ▼
Get consumer handle → Start consuming
    │
    ▼
┌──────────────────────────────────────────┐
│  INFINITE LOOP                            │
│                                          │
│  Wait for next message...                │
│      │                                   │
│      ▼                                   │
│  Message arrives (e.g., Seq #1)          │
│      │                                   │
│      ▼                                   │
│  Decode: "BBQ Chicken Pizza"             │
│      │                                   │
│      ▼                                   │
│  Process (print to console)              │
│      │                                   │
│      ▼                                   │
│  m.ack() → Tell NATS "I'm done with #1" │
│      │                                   │
│      ▼                                   │
│  NATS moves bookmark to #2              │
│      │                                   │
│      └──► Wait for next message...       │
└──────────────────────────────────────────┘
```

#### `run()` vs `robustRun()` Comparison

|                           | `run()`              | `robustRun()`                               |
| ------------------------- | -------------------- | ------------------------------------------- |
| **Consumer creation**     | ❌ Assumes it exists | ✅ Creates if missing (`jsm.consumers.add`) |
| **Fails if no consumer?** | ✅ Yes — throws 404  | ❌ No — creates it first                    |
| **Production ready?**     | Not recommended      | ✅ Recommended                              |

---

## Running the Demo

### Step 1: Start NATS with JetStream

```bash
docker run -d --name nats-main -p 4222:4222 nats:latest --js
```

### Step 2: Create the Stream (One-Time)

```bash
node jetstream/setup_stream.js
```

Expected output:

```
🛠  Creating the stream...
✅ Stream 'PIZZA_SHOP' created! It is listening to 'orders.>'
```

### Step 3: Publish an Order (Even Before Kitchen is Running!)

```bash
node jetstream/js_front_desk.js
```

Expected output:

```
📝 Front Desk: Sending order for BBQ Chicken Pizza...
✅ Server confirmed storage. Sequence #: 1
```

> 💡 **Notice:** The order is stored even though no consumer is running! In Core NATS this would be lost.

### Step 4: Start the Kitchen Consumer

```bash
node jetstream/js_kitchen.js
```

Expected output:

```
👨‍🍳 JetStream Kitchen (Resilient) is open...
🔔 RECEIVED (Seq: 1): BBQ Chicken Pizza
```

> 🎉 **The message was stored and delivered even though the consumer started AFTER the publisher!**

### Step 5: Publish More Orders (In Another Terminal)

```bash
node jetstream/js_front_desk.js
```

The kitchen terminal will immediately show:

```
🔔 RECEIVED (Seq: 2): BBQ Chicken Pizza
```

---

## Message Lifecycle with Acks

```
Timeline:
──────────────────────────────────────────────────────────────────────
t=0   Stream "PIZZA_SHOP" created
t=1   js_front_desk publishes "BBQ Chicken" → stored as Seq #1
t=2   js_front_desk publishes "Pepperoni"   → stored as Seq #2
t=3   js_kitchen connects, consumer position = 0 (start)
t=4   NATS delivers Seq #1 to kitchen
t=5   Kitchen processes and calls m.ack() → position moves to 1
t=6   NATS delivers Seq #2 to kitchen
t=7   Kitchen CRASHES before calling m.ack()!! 💥
t=8   NATS waits... no ack received... timeout...
t=9   Kitchen restarts, reconnects with same durable_name
t=10  NATS redelivers Seq #2 (since it was never acked)
t=11  Kitchen processes Seq #2 and calls m.ack() → position moves to 2
──────────────────────────────────────────────────────────────────────
                                                   ✅ No message lost!
```

---

## Consumer Deep Dive

### Ack Policies

| Policy       | Behavior                                       | Use Case                                                  |
| ------------ | ---------------------------------------------- | --------------------------------------------------------- |
| `"explicit"` | Must manually call `m.ack()`                   | Production — you control exactly when a message is "done" |
| `"none"`     | No ack needed. NATS considers delivered = done | Fire-and-forget consumers (logging, metrics)              |
| `"all"`      | Acking message #5 acks all messages ≤ #5       | Batch processing                                          |

### Durable vs Ephemeral Consumers

|                          | Durable               | Ephemeral                  |
| ------------------------ | --------------------- | -------------------------- |
| **Has `durable_name`?**  | ✅ Yes                | ❌ No                      |
| **Survives disconnect?** | ✅ Remembers position | ❌ Destroyed on disconnect |
| **Use case**             | Production workloads  | Temporary/ad-hoc queries   |

### Consumer Position (The Bookmark 🔖)

```
Stream Messages:  [#1] [#2] [#3] [#4] [#5] [#6]
                                  ▲
                                  │
                    Consumer "kitchen_processor"
                    Last Acked: #3
                    Next Delivery: #4

  ✅ Processed     ✅ Processed    ✅ Processed    ⏳ Pending    ⏳ Pending    ⏳ Pending
```

---

## Error Scenarios & Recovery

### Scenario 1: Consumer Crashes Mid-Processing

```
1. Consumer receives message #4
2. Consumer crashes before calling m.ack()
3. NATS waits for ack timeout (default: 30s)
4. No ack → NATS marks #4 as "pending redelivery"
5. Consumer reconnects (same durable_name)
6. NATS redelivers message #4
7. Consumer processes and acks → #4 is done
```

**Result:** No message lost ✅

### Scenario 2: Publisher Sends While No Consumer is Online

```
1. Publisher sends message #5 to "orders.new"
2. Stream "PIZZA_SHOP" captures it (subject matches "orders.>")
3. Message is stored on disk as Seq #5
4. Consumer comes online later
5. Consumer reads from its last position → gets #5
```

**Result:** No message lost ✅

### Scenario 3: NATS Server Restarts

```
1. Stream has messages #1-#10 stored with storage: "file"
2. NATS server restarts
3. Stream loads messages from disk
4. All messages #1-#10 are available
5. Consumer reconnects, resumes from last acked position
```

**Result:** No message lost ✅ (if storage is `"file"`, not `"memory"`)

---

## Common Errors & Fixes

| Error                               | Cause                           | Fix                                                                           |
| ----------------------------------- | ------------------------------- | ----------------------------------------------------------------------------- |
| `NatsError: 503`                    | JetStream not enabled on server | Start server with `--js` flag: `nats:latest --js`                             |
| `NatsError: 404 stream not found`   | Stream doesn't exist yet        | Run `node jetstream/setup_stream.js` first                                    |
| `NatsError: 404 consumer not found` | Consumer not created            | Use `robustRun()` which creates consumer automatically, or create it manually |
| `NatsError: 400 invalid JSON`       | Incorrect enum values in config | Use lowercase for enums: `"explicit"` not `"Explicit"`, `"file"` not `"File"` |
| `Stream lost after restart`         | Docker container has no volume  | Add `-v nats-data:/tmp/nats` to persist data                                  |

---

## Quick Reference

### Common JetStream API Methods

```javascript
// --- Admin (jetstreamManager) ---
const jsm = await nc.jetstreamManager();

// Create a stream
await jsm.streams.add({
  name: "MY_STREAM",
  subjects: ["events.>"],
  storage: "file",
});

// List streams
const streams = await jsm.streams.list().next();

// Delete a stream
await jsm.streams.delete("MY_STREAM");

// Create a consumer
await jsm.consumers.add("MY_STREAM", {
  durable_name: "my_consumer",
  ack_policy: "explicit",
});

// --- Client (jetstream) ---
const js = nc.jetstream();

// Publish with ack
const pubAck = await js.publish("events.new", sc.encode("data"));

// Get consumer handle
const consumer = await js.consumers.get("MY_STREAM", "my_consumer");

// Consume messages
const messages = await consumer.consume();
for await (const m of messages) {
  // process m
  m.ack();
}
```

---

## Next Steps

- 🔄 Add **Request/Reply** pattern for synchronous-style communication
- ⚖️ Add **Queue Groups** for load balancing across multiple consumers
- 📊 Add **Key-Value Store** (NATS KV) — built on JetStream
- 🔐 Add **authentication and authorization**
- 📈 Monitor with **NATS CLI** (`nats stream info PIZZA_SHOP`)
