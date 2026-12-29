import amqp from "amqplib";

/**
 * 30-second module header
 * Role: Producer for a direct-exchange welcome-email event.
 * Topology: Exchange learning.events (direct, durable); routing key email.welcome;
 *           queue binding(s): not specified here (see consumer).
 *           DLX/DLQ: not specified in this snippet.
 * Payload: { event: "WELCOME_EMAIL_REQUESTED", userId: string, email: string,
 *            timestamp: string (ISO-8601) }
 * Delivery: persistent, application/json publish; broker confirm/mandatory semantics:
 *           not specified; channel/connection close after the client publish call.
 * Failure/shutdown: startup/configuration/connect/assert/publish failures reach the
 *                   top-level catch, set process.exitCode=1; no signal cleanup is implemented.
 */
const RABBITMQ_URL = process.env.RABBITMQ_URL;
const EXCHANGE_NAME = "learning.events";
const ROUTING_KEY = "email.welcome";

/**
 * Publishes one welcome-email event to learning.events.
 * Inputs: RABBITMQ_URL and the hard-coded event payload.
 * Side effects: opens AMQP connection/channel, declares the exchange, publishes one
 *               persistent JSON message, then closes channel and connection.
 * Failure/edge behavior: missing RABBITMQ_URL or AMQP operation errors reject and are
 *                        handled by sendMessage().catch; no retry or broker-confirm wait.
 */
async function sendMessage() {
    // WHY: fail before attempting broker I/O when the required configuration is absent.
    if (!RABBITMQ_URL) {
        throw new Error("RABBITMQ_URL is not configured");
    }

    const connection = await amqp.connect(RABBITMQ_URL);
    const channel = await connection.createChannel();

    console.log("Connected to RabbitMQ");

    // WHY: durable declaration lets this producer establish the topology independently.
    await channel.assertExchange(EXCHANGE_NAME, "direct", {
        durable: true
    });

    const message = {
        event: "WELCOME_EMAIL_REQUESTED",
        userId: "user_123",
        email: "student@example.com",
        timestamp: new Date().toISOString()
    };

    const messageBuffer = Buffer.from(
        JSON.stringify(message)
    );

    // WHY: persistent metadata requests disk-backed broker retention; acceptedByClient
    //      reflects channel-buffer acceptance, not a broker-confirm result.
    const acceptedByClient = channel.publish(
        EXCHANGE_NAME,
        ROUTING_KEY,
        messageBuffer,
        {
            persistent: true,
            contentType: "application/json"
        }
    );

    console.log("Message published:", message);
    console.log("Client write buffer status:", acceptedByClient);

    await channel.close();
    await connection.close();

    console.log("Producer disconnected");
}

sendMessage().catch((error) => {
    console.error("Producer error:", error);
    process.exitCode = 1;
});