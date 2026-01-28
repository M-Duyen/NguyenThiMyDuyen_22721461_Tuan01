const express = require("express");
const amqp = require("amqplib");

const app = express();
app.use(express.json());

const RABBITMQ_URL = "amqp://user:password@rabbitmq:5672";
const QUEUE = "heartbeat_queue";
const DEAD_LETTER_QUEUE = "heartbeat_queue.dlq";

let channel;

async function connectRabbitMQ() {
    while (true) {
        try {
            const conn = await amqp.connect(RABBITMQ_URL);
            channel = await conn.createChannel();

            console.log("Producer connected to RabbitMQ");
            break;
        } catch (err) {
            console.error("⏳ Failed to connect to RabbitMQ, retrying in 5 seconds...");
            await new Promise(res => setTimeout(res, 5000));
        }
    }
}

app.post("/heartbeat", (req, res) => {
    const { deviceId, bpm } = req.body;

    if (!deviceId || bpm === undefined) {
        return res.status(400).json({ error: "DeviceId and bpm are required" });
    }

    const data = {
        deviceId,
        bpm,
        timestamp: new Date()
    };

    if (!channel) {
        return res.status(500).json({ error: "RabbitMQ channel is not available" });
    }

    if (isNaN(bpm) || bpm < 0 || bpm > 200) {
        channel.sendToQueue(DEAD_LETTER_QUEUE, Buffer.from(JSON.stringify(data)), { persistent: true });
        console.log("Dữ liệu sai - Đã đẩy vào DLQ:", data);
        return res.status(202).json({ status: "error_sent_to_dlq", dataSent: data });
    } 

    channel.sendToQueue(QUEUE, Buffer.from(JSON.stringify(data)), { persistent: true });
    console.log("Dữ liệu hợp lệ - Đã đẩy vào Queue chính:", data);
    
    res.status(200).json({ status: "sent", dataSent: data });
});

connectRabbitMQ();

app.listen(3000, "0.0.0.0", () => {
    console.log("🚀 Producer service listening on port 3000");
});
