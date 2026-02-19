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