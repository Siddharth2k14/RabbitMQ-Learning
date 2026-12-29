import amqp from "amqplib";

/**
 * 30-second module header
 * Role: Producer for a fanout exchange event.
 * Topology: Exchange learning.fanout (fanout, durable); routing key ""; queue bindings:
 *           not specified here (see fanout.consumer); DLX/DLQ: not specified.
 * Payload: { event: "USER_REGISTERED", userId: string, email: string,
 *            timeStamp: string (ISO-8601) }
 * Delivery: persistent, application/json publish; routing key is empty and fanout routing
 *           ignores it; broker confirm/mandatory semantics: not specified.
 * Failure/shutdown: startup/configuration/connect/assert/publish failures reach the
 *                   top-level catch, set process.exitCode=1; no signal cleanup is implemented.
 */
const RABBITMQ_URL = process.env.RABBITMQ_URL;
const EXCHANGE = "learning.fanout";

/**
 * Publishes one registered-user event to the fanout exchange.
 * Inputs: RABBITMQ_URL and the hard-coded event payload.
 * Side effects: opens AMQP connection/channel, declares the exchange, publishes one
 *               persistent JSON message, then closes channel and connection.
 * Failure/edge behavior: missing RABBITMQ_URL or AMQP operation errors reject and are
 *                        handled by publishEvent().catch; no retry or broker-confirm wait.
 */
async function publishEvent() {
    // WHY: fail before attempting broker I/O when the required configuration is absent.
    if (!RABBITMQ_URL) {
        throw new Error("RABBITMQ_URL is not configured");
    }

    const connection = await amqp.connect(RABBITMQ_URL);
    const channel = await connection.createChannel();

    await channel.assertExchange(EXCHANGE, "fanout", {
        durable: true
    });

    const event = {
        event: "USER_REGISTERED",
        userId: "user_123",
        email: "student@example.com",
        timeStamp: new Date().toISOString()
    };

    const message = Buffer.from(JSON.stringify(event));
    // WHY: fanout exchanges ignore the routing key, so "" is used while the exchange
    //      delivers the publish to its bound queues.
    channel.publish(EXCHANGE, "", message, {
        persistent: true,
        contentType: "application/json"
    });

    console.log("Publisher Fanout event:", event);
    await channel.close();
    await connection.close();
}

publishEvent().catch((error) => {
    console.error("Fanout producer error:", error);
    process.exitCode = 1;
});