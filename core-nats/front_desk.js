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