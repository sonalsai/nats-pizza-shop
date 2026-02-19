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