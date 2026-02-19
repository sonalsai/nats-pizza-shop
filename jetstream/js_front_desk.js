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