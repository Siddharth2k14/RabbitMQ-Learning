import amqp from "amqplib";

const RABBITMQ_URL = process.env.RABBITMQ_URL;
const QUEUE_NAME = "learning.recovery";

async function publishMessages() {
    if (!RABBITMQ_URL) {
        throw new Error("RABBITMQ_URL is not configured");
    }

    const connection = await amqp.connect(RABBITMQ_URL);

    const channel = await connection.createConfirmChannel();

    try {
        await channel.assertQueue(QUEUE_NAME, {
            durable: true
        });

        const events = [
            { id: 201, task: "Send verification email" },
            { id: 202, task: "Create notification" },
            { id: 203, task: "Update habit streak" },
            { id: 204, task: "Generate activity report" }
        ];

        for (const event of events) {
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

        await channel.waitForConfirms();

        console.log("All messages confirmed by RabbitMQ");

    } finally {
        await channel.close();
        await connection.close();
    }
}

publishMessages().catch((error) => {
    console.error("Producer error:", error);
    process.exitCode = 1;
});