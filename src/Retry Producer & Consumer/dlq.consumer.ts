import amqp from "amqplib";
import { DLQ_QUEUE, setupRetryTopology } from "./retry.topology";

const RABBITMQ_URL = process.env.RABBITMQ_URL;

async function startDLQConsumer() {
    if (!RABBITMQ_URL) {
        throw new Error("RABBITMQ_URL is not configured");
    }

    const connection = await amqp.connect(RABBITMQ_URL);
    const channel = await connection.createChannel();

    await setupRetryTopology(channel);
    console.log("Dead Letter Queue inspector started");

    const { consumerTag } = await channel.consume(DLQ_QUEUE, (message) => {
        if (!message) return;
        console.log("\nDead Letter");
        const msg = message.content.toString();
        const reason = message.properties.headers?.["x-final-error"];
        const dlq_exchange = message.properties.headers?.["x-death"];
        console.log("Message: ", msg);
        console.log("Reason: ", reason);
        console.log("Dead-letter metadata: ", dlq_exchange);

        channel.ack(message);
        console.log("DLQ message acknowledged");
    }, {
        noAck: false
    });

    process.once("SIGINT", async () => {
        console.log("\nStopping DLQ inspector...");

        await channel.cancel(consumerTag);
        await channel.close();
        await connection.close();

        process.exit(0);
    });
}

startDLQConsumer().catch((error) => {
    console.error("DLQ consumer error:", error);
    process.exitCode = 1;
});