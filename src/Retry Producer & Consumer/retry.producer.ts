import amqp from "amqplib";
import { MAIN_EXCHANGE, MAIN_ROUTING_KEY, setupRetryTopology } from "./retry.topology";

const RABBITMQ_URL = process.env.RABBITMQ_URL;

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