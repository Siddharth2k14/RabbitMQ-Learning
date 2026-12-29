import amqp from "amqplib";

/*
 * 30-second Module Header
 * Role: standard-channel producer.
 * Topology: sends to durable queue `learning.reliability` through the broker's
 * default exchange using the queue name as the routing key; exchange type:
 * not specified by this file (the default exchange is used implicitly).
 * Payload: `{ id: number, task: string }` (1 through 5 in this sample).
 * Delivery/failure semantics: publishes persistent JSON messages but does not
 * use publisher confirms or await send completion. Queue durability: durable.
 * No consumer ack/nack or process signal cleanup is implemented here.
 */

const RABBITMQ_URL = process.env.RABBITMQ_URL;
const QUEUE_NAME = "learning.reliability";

/**
 * Publishes five sample events.
 * Inputs: RABBITMQ_URL (required); external side effects: connects to RabbitMQ,
 * asserts the queue, publishes messages, then closes the channel and connection.
 * Failure behavior: missing RABBITMQ_URL throws; connection/channel/assert/send
 * or close failures reject and are handled by publishMessages().catch().
 */
async function publishMessages() {
    if (!RABBITMQ_URL) {
        throw new Error("RABBITMQ_URL is not configured");
    }

    const connection = await amqp.connect(RABBITMQ_URL);
    const channel = await connection.createChannel();

    await channel.assertQueue(QUEUE_NAME, {
        durable: true
    });

    const messages = [
        { id: 1, task: "Send welcome email" },
        { id: 2, task: "Create notification" },
        { id: 3, task: "Update user activity" },
        { id: 4, task: "Generate report" },
        { id: 5, task: "Send verification email" }
    ];

    for (const event of messages) {
        channel.sendToQueue(
            QUEUE_NAME,
            Buffer.from(JSON.stringify(event)),
            {
                persistent: true,
                contentType: "application/json"
            }
        );

        console.log("Published:", event);
    }

    await channel.close();
    await connection.close();
}

publishMessages().catch((error) => {
    console.error("Producer error:", error);
    process.exitCode = 1;
});

/*
 * Watch Out / Notes
 * - This channel is not a confirm channel and sendToQueue() return values are
 *   not checked, so publication success is not confirmed.
 * - No try/finally cleanup: channel/connection closure is skipped if a publish
 *   step throws.
 */