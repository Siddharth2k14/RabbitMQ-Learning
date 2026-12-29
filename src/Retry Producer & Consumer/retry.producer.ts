import amqp from "amqplib";
import { MAIN_EXCHANGE, MAIN_ROUTING_KEY, setupRetryTopology } from "./retry.topology";

/**
 * 30-second module header — Role: producer.
 * Exchange/queue/routing key: learning.retry.events (direct) -> learning.retry.main via email.requested.
 * Payload: { id: string, event: string, email: string, failuresBeforeSuccess: number }.
 * Delivery/failure semantics: persistent JSON publish; confirm channel and waitForConfirms; no per-message ack/nack.
 * Shutdown: closes confirm channel and connection after publishes; no SIGINT/SIGTERM handler.
 * Environment: RABBITMQ_URL. Credentials must be supplied externally and must not be documented verbatim.
 */
const RABBITMQ_URL = process.env.RABBITMQ_URL;

/**
 * Connects, initializes topology, publishes fixed events, waits for broker confirms, and closes resources.
 * Inputs: RABBITMQ_URL and the fixed events array.
 * Side effects: AMQP connection/channel, broker publishes, and console output.
 * Failure behavior: missing URL or any connection/setup/publish/confirm failure rejects to publishMessages().catch;
 * that handler sets process.exitCode = 1. It does not have a signal cleanup path.
 */
async function publishMessages() {
    if (!RABBITMQ_URL) {
        throw new Error("RABBITMQ_URL is not configured");
    }

    const connection = await amqp.connect(RABBITMQ_URL);
    const channel = await connection.createConfirmChannel();

    await setupRetryTopology(channel);

    const events = [
        {
            id: "email_101",
            event: "WELCOME_EMAIL_REQUESTED",
            email: "student@example.com",
            failuresBeforeSuccess: 2
        },
        {
            id: "email_102",
            event: "VERIFICATION_EMAIL_REQUESTED",
            email: "another@example.com",
            failuresBeforeSuccess: 100
        }
    ];

    for (const event of events) {
        // Persistence and confirm mode protect against in-process loss, not consumer processing failure.
        channel.publish(
            MAIN_EXCHANGE,
            MAIN_ROUTING_KEY,
            Buffer.from(JSON.stringify(event)),
            {
                persistent: true,
                contentType: "application/json",
                messageId: event.id
            }
        );

        console.log("Published:", event.id);
    }

    await channel.waitForConfirms();
    console.log("RabbitMQ confirmed all messages");
    
    await channel.close();
    await connection.close();
}

publishMessages().catch((error) => {
    console.error("Retry producer error:", error);
    process.exitCode = 1;
});