import amqp from "amqplib";

const RABBITMQ_URL = process.env.RABBITMQ_URL;
const QUEUE_NAME = "learning.reliability";

async function publishMessages() {
    if (!RABBITMQ_URL) {
        throw new Error("RABBITMQ_URL is not configured");
    }

    const connection = await amqp.connect(RABBITMQ_URL);

    // Create a Confirm Channel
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

    // Wait for RabbitMQ to confirm all outstanding publishes
    await channel.waitForConfirms();

    console.log("RabbitMQ confirmed all published messages");

    await channel.close();
    await connection.close();
}

publishMessages().catch((error) => {
    console.error("Confirm producer error:", error);
    process.exitCode = 1;
});