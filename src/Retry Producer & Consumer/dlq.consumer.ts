import amqp from "amqplib";
import { DLQ_QUEUE, setupRetryTopology } from "./retry.topology";

/**
 * 30-second module header — Role: dead-letter queue inspector.
 * Exchange/queue/routing key: learning.retry.dlx (direct) -> learning.retry.dead via email.dead.
 * Payload: original JSON message bytes plus copied properties/headers and x-final-error.
 * Delivery/failure semantics: noAck:false, logs dead-letter data, then acks each delivery.
 * Shutdown: SIGINT cancels, closes channel/connection, then exits; SIGTERM is not handled.
 * Environment: RABBITMQ_URL. Credentials must be supplied externally and must not be documented verbatim.
 */
const RABBITMQ_URL = process.env.RABBITMQ_URL;

/**
 * Starts the DLQ inspector and acknowledges deliveries after logging.
 * Inputs: RABBITMQ_URL.
 * Side effects: AMQP connection/channel, topology setup, DLQ consume, logs, and ack.
 * Failure behavior: missing URL/setup/start errors reject to startDLQConsumer().catch and set
 * process.exitCode = 1. No handler-level try/catch; broker/channel failures can escape callback handling.
 */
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
        // This variable is the broker's x-death array, despite its current dlq_exchange name.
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