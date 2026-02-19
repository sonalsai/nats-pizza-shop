# 🍕 NATS Pizza Shop

> Learn NATS messaging by running a virtual Pizza Shop!

A hands-on project demonstrating **NATS Pub/Sub** and **JetStream** using a Pizza Shop analogy — with publishers, subscribers, streams, and consumers.

---

## 📁 Project Structure

```
nats-pizza-shop/
│
├── core-nats/                      # Core NATS (fire-and-forget pub/sub)
│   ├── front_desk.js               #   Publisher — sends an order
│   ├── kitchen.js                  #   Subscriber — receives orders
│   └── driver.js                   #   Wildcard Subscriber — listens to all order events
│
├── jetstream/                      # JetStream (persistent + guaranteed delivery)
│   ├── setup_stream.js             #   Admin — creates the PIZZA_SHOP stream
│   ├── js_front_desk.js            #   Publisher — publishes with server confirmation
│   └── js_kitchen.js               #   Consumer — processes with acknowledgments
│
├── docs/                           # Documentation
│   ├── 01-what-is-nats.md          #   What is NATS & Pub/Sub?
│   ├── 02-core-nats.md             #   Core NATS — setup & architecture
│   └── 03-jetstream.md             #   JetStream — setup & architecture
│
├── package.json
├── .gitignore
└── README.md                       # You are here
```

---

## 🚀 Quick Start

### Prerequisites

- **Node.js** v16+
- **Docker**

### 1. Install Dependencies

```bash
npm install
```

### 2. Start NATS Server

```bash
# With JetStream enabled (recommended)
docker run -d --name nats-main -p 4222:4222 nats:latest --js
```

### 3. Try Core NATS

```bash
# Terminal 1: Start the kitchen
node core-nats/kitchen.js

# Terminal 2: Start the driver
node core-nats/driver.js

# Terminal 3: Place an order
node core-nats/front_desk.js
```

### 4. Try JetStream

```bash
# Step 1: Create the stream (one-time)
node jetstream/setup_stream.js

# Step 2: Publish an order
node jetstream/js_front_desk.js

# Step 3: Consume orders (even old ones!)
node jetstream/js_kitchen.js
```

---

## 📖 Documentation

| Doc                                                     | Description                                                              |
| ------------------------------------------------------- | ------------------------------------------------------------------------ |
| [01 - What is NATS & Pub/Sub?](docs/01-what-is-nats.md) | Introduction to NATS, Pub/Sub pattern, terminology, and comparisons      |
| [02 - Core NATS](docs/02-core-nats.md)                  | Core NATS architecture, code walkthrough, wildcards, and limitations     |
| [03 - JetStream](docs/03-jetstream.md)                  | JetStream streams, consumers, acks, code walkthrough, and error handling |

---

## 🛠 Tech Stack

- **Runtime:** Node.js
- **NATS Client:** [nats](https://www.npmjs.com/package/nats) v2.29.3
- **NATS Server:** Via Docker (`nats:latest`)
