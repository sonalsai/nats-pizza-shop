// js_kitchen.js
const { connect, StringCodec } = require("nats");

async function run() {
    const nc = await connect({ servers: "localhost:4222" });
    const sc = StringCodec();
    const js = nc.jetstream();

    console.log("👨‍🍳 JetStream Kitchen is open...");

    // 1. Ask for the stream context
    // We create a "Consumer" - essentially a client with a memory
    const consumer = await js.consumers.get("PIZZA_SHOP", "kitchen_processor");

    // If the consumer doesn't exist yet, we could create it, but for simplicity
    // we will usually let the code above handle it or create it on the fly 
    // using a slightly different method. 

    // Let's use the easiest method to get messages:
    const messages = await consumer.consume();

    console.log("   Waiting for stored or new orders...");

    // 2. Process messages
    for await (const m of messages) {
        const data = sc.decode(m.data);

        console.log(`🔔 PROCESSING ORDER #${m.seq}: [ ${data} ]`);

        // Simulate cooking time
        await new Promise(r => setTimeout(r, 1000));

        // 3. IMPORTANT: Tell server we are done
        // If we don't do this, NATS thinks we crashed and will send it again later.
        m.ack();
        console.log("   --- Order Complete (Ack sent) ---");
    }
}

// Note: For this to work cleanly, we usually create the consumer configuration first.
// But the code below is a more robust "Upsert" way to ensure the consumer exists.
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

robustRun();