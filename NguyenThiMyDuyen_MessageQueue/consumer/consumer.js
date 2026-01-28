const amqp = require("amqplib");

const RABBITMQ_URL = process.env.RABBITMQ_URL || "amqp://user:password@rabbitmq:5672";
const QUEUE = "heartbeat_queue";
const DEAD_LETTER_QUEUE = "heartbeat_queue.dlq";

async function startConsumer() {
  while (true) {
    try {
      const conn = await amqp.connect(RABBITMQ_URL);
      const channel = await conn.createChannel();

      await channel.assertQueue(DEAD_LETTER_QUEUE, { durable: true });

      await channel.assertQueue(QUEUE, {
        durable: true,
        deadLetterExchange: "", 
        deadLetterRoutingKey: DEAD_LETTER_QUEUE,
      });

      channel.prefetch(1);
      console.log("Consumer connected to RabbitMQ. Waiting for messages...");

      channel.consume(QUEUE, (msg) => {
        if (msg !== null) {
          try {
            const data = JSON.parse(msg.content.toString());

            if (typeof data.bpm !== "number" || data.bpm < 0) {
              throw new Error("Invalid BPM data");
            }

            if (data.bpm < 60 || data.bpm > 100) {
              console.warn(`ALERT: Device ${data.deviceId} - Abnormal BPM: ${data.bpm}`);
            } else {
              console.log(`OK: Device ${data.deviceId} - BPM: ${data.bpm}`);
            }

            channel.ack(msg);
          } catch (err) {
            console.error("ERROR: Processing error, moving to DLQ:", err.message);
            channel.nack(msg, false, false);
          }
        }
      });

      conn.on("error", (err) => { throw err; });
      conn.on("close", () => { throw new Error("Connection closed"); });

      break;
    } catch (err) {
      console.log("⏳ Consumer waiting for RabbitMQ...");
      await new Promise((r) => setTimeout(r, 5000));
    }
  }
}

startConsumer();
