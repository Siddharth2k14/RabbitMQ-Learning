import amqp from "amqplib";

const RABBITMQ_URL = process.env.RABBITMQ_URL;
const QUEUE_NAME = "learning.reliability";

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