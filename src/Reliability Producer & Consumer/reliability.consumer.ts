import amqp from "amqplib";

/*
 * 30-second Module Header
 * Role: consumer/worker.
 * Topology: consumes durable queue `learning.reliability`; exchange, exchange
 * type, routing key, DLX, and DLQ are not specified in this file.
 * Payload: expected JSON object with `id`; producers also provide `task`, and
 * the optional `shouldFail` field triggers simulated failure. The exact shape
 * accepted by this consumer is not otherwise validated.
 * Delivery/failure semantics: manual acknowledgements (`noAck: false`), prefetch
 * 2, successful handlers `ack`, thrown handler/JSON-processing failures `nack`
 * with requeue false. SIGINT cancels, closes channel/connection, and exits.
 * SIGTERM cleanup is not implemented.
 */

const RABBITMQ_URL = process.env.RABBITMQ_URL;
const QUEUE_NAME = "learning.reliability";

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

/**
 * Starts the reliability consumer and registers SIGINT cleanup.
 * Inputs: RABBITMQ_URL (required); external side effects: connects to RabbitMQ,
 * asserts the queue, registers a consumer, and processes messages.
 * Failure behavior: missing RABBITMQ_URL or startup failures reject and are
 * handled by startConsumer().catch(). Per-message JSON/processing failures
 * are logged and nacked without requeue.
 */
async function startConsumer() {
    if (!RABBITMQ_URL) {
        throw new Error("RABBITMQ_URL is not configured");
    }

    const connection = await amqp.connect(RABBITMQ_URL);
    const channel = await connection.createChannel();

    await channel.assertQueue(QUEUE_NAME, {
        durable: true
    });

    // At most two unacked deliveries are assigned to this consumer, bounding in-flight work.
    await channel.prefetch(2);

    console.log("Reliability consumer started");
    console.log("Prefetch count: 2");
    console.log("Waiting for messages...");

    const { consumerTag } = await channel.consume(
        QUEUE_NAME, async (message) => {
            if (!message) return;
            const content = message.content.toString();
            console.log("\nReceived:", content);
            console.log("Redelivered:", message.fields.redelivered);

            try {
                const event = JSON.parse(content);
                console.log("Processing:", event.id);
                await sleep(5000);
                if (event.shouldFail) {
                    throw new Error("Simulated processing failure");
                }

                console.log("Processing completed:", event.id);
                channel.ack(message);
                console.log("ACK sent:", event.id);
            } catch (error) {
                console.error("Processing failed:", error);
                // This poison/redelivery path is not requeued, so repeated processing is avoided.
                channel.nack(message, false, false);
            }
        }, {
            // Manual acknowledgement keeps delivery outcome under application control.
            noAck: false
        }
    );

    process.once("SIGINT", async () => {
        console.log("\nStopping consumer....");
        // Stop deliveries first so the channel is not closed while the consumer is active.
        await channel.cancel(consumerTag);
        await channel.close();
        await connection.close();
        console.log("Consumer stopped");
        process.exit(0);
    });
}

startConsumer().catch((error) => {
    console.error("Consumer error:", error);
    process.exitCode = 1;
});

/*
 * Watch Out / Notes
 * - A malformed JSON body is nacked with requeue false; no DLX/DLQ is configured
 *   in this file, so its destination is not specified.
 * - SIGTERM is not handled, and SIGINT cleanup has no try/finally or error
 *   handling.
 * - JSON shape is not validated; missing id may produce undefined logs rather
 *   than a processing failure.
 * - With prefetch 2, two asynchronous consumer callbacks can run concurrently;
 *   the async consume callback is invoked without awaiting all channel operations.
 */