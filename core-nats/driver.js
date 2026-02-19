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