import amqp from "amqplib";

/*
 * 30-second Module Header
 * Role: confirm-channel producer.
 * Topology: sends to durable queue `learning.reliability` through the broker's
 * default exchange using the queue name as the routing key; exchange type:
 * not specified by this file (the default exchange is used implicitly).
 * Payload: `{ id: number, task: string }` (101/102/103 in this sample).
 * Failure semantics: `waitForConfirms()` waits for RabbitMQ to acknowledge all
 * outstanding publishes. Queue durability: durable. Producer delivery
 * properties: persistent and `application/json`. No consumer ack/nack or
 * process signal cleanup is implemented here.
 */

const RABBITMQ_URL = process.env.RABBITMQ_URL;
const QUEUE_NAME = "learning.reliability";

/**
 * Publishes three sample events and waits for broker confirms.
 * Inputs: RABBITMQ_URL (required); external side effects: connects to RabbitMQ,
 * asserts the queue, publishes messages, waits for confirms, then closes the
 * channel and connection.
 * Failure behavior: missing RABBITMQ_URL throws; connection/channel/assert/send
 * or confirm failures reject and are handled by publishMessages().catch().
 */
async function publishMessages() {
    if (!RABBITMQ_URL) {
        throw new Error("RABBITMQ_URL is not configured");
    }

    const connection = await amqp.connect(RABBITMQ_URL);

    // Confirm mode lets waitForConfirms() detect broker rejection or publish failures.
    const channel = await connection.createConfirmChannel();

    await channel.assertQueue(QUEUE_NAME, {
        durable: true
    });

    const messages = [
        { id: 101, task: "Send welcome email" },
        { id: 102, task: "Create notification" },
        { id: 103, task: "Update user activity" }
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

        console.log("Published:", event.id);
    }

    // Confirm all outstanding sends before treating the batch as successfully published.
    await channel.waitForConfirms();

    console.log("RabbitMQ confirmed all published messages");

    await channel.close();
    await connection.close();
}

publishMessages().catch((error) => {
    console.error("Confirm producer error:", error);
    process.exitCode = 1;
});

/*
 * Watch Out / Notes
 * - sendToQueue() return-value backpressure is not awaited or inspected.
 * - Confirm-channel publish success is batch-verified only after waitForConfirms();
 *   per-message retry/idempotency is not implemented.
 * - No try/finally cleanup: channel/connection closure is skipped if a publish
 *   or confirm step throws.
 */