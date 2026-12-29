import amqp from "amqplib";

/**
 * 30-second module header
 * Role: Consumer/worker for all fanout exchange queues.
 * Topology: Exchange learning.fanout (fanout, durable); queues learning.fanout.email,
 *           learning.fanout.notification, learning.fanout.whatsapp (durable); fanout
 *           bindings use routing key ""; DLX/DLQ: not specified.
 * Payload: expected JSON object; code does not validate or require fields.
 * Delivery: manual ack (noAck:false), prefetch(1), malformed/handler JSON parse failures
 *           nack with requeue=false. No requeue policy for other failures is specified.
 * Failure/shutdown: startup/configuration/connect/topology/consume failures reach the
 *                   top-level catch, set process.exitCode=1; SIGINT cancels all consumers
 *                   and closes channel/connection. SIGTERM cleanup: not implemented.
 */
const RABBITMQ_URL = process.env.RABBITMQ_URL;
const EXCHANGE = "learning.fanout";
const QUEUES = [
    "learning.fanout.email",
    "learning.fanout.notification",
    "learning.fanout.whatsapp",
];

/**
 * Establishes fanout topology and starts one consumer per queue.
 * Inputs: RABBITMQ_URL and the module constants.
 * Side effects: opens AMQP connection/channel, declares exchange and three durable queues,
 *               binds and consumes from each, logs, and acknowledges/nacks deliveries.
 *               SIGINT cancels every consumer tag and closes channel/connection.
 * Failure/edge behavior: missing RABBITMQ_URL or AMQP startup/topology/consume errors reject
 *                        and are handled by startConsumer().catch. Invalid JSON or processing
 *                        exceptions enter the callback catch and nack without requeue.
 */
async function startConsumer() {
    // WHY: fail before attempting broker I/O when the required configuration is absent.
    if (!RABBITMQ_URL) {
        throw new Error("RABBITMQ_URL is not configured");
    }

    const connection = await amqp.connect(RABBITMQ_URL);
    const channel = await connection.createChannel();

    await channel.assertExchange(EXCHANGE, "fanout", {
        durable: true
    });

    for (const queue of QUEUES) {
        await channel.assertQueue(queue, {
            durable: true
        });

        await channel.bindQueue(queue, EXCHANGE, "");
        console.log(`Bound ${queue} to ${EXCHANGE}`);
    }

    // WHY: prefetch(1) applies per channel and limits outstanding unacknowledged deliveries
    //      across all consumers sharing this channel.
    await channel.prefetch(1);

    // One consumer is started for each queue.
    const consumers: string[] = [];
    for (const queue of QUEUES) {
        const result = await channel.consume(
            queue, (message) => {
                if (!message) return;
                try {
                    const event = JSON.parse(message.content.toString());
                    console.log(`Received by ${queue}:`, event);
                    channel.ack(message);
                } catch (error) {
                    console.error("Processing failed:", error);
                    channel.nack(message, false, false);
                }
            }, {
                noAck: false
            }
        );

        consumers.push(result.consumerTag);
    }

    console.log("Fanout consumers are running");

    process.once("SIGINT", async () => {
        console.log("\nStopping consumers....");
        // WHY: cancel all deliveries before closing the shared channel and connection.
        for (const tag of consumers) {
            await channel.cancel(tag);
        }

        await channel.close();
        await connection.close();
        process.exit(0);
    });
}

startConsumer().catch((error) => {
    console.error("Fanout consumer error:", error);
    process.exitCode = 1;
});