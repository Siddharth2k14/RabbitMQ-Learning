import amqp from "amqplib";
const RABBITMQ_URL = process.env.RABBITMQ_URL;
const QUEUE_NAME = "learning.reliability";

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

async function startConsumer() {
    if (!RABBITMQ_URL) {
        throw new Error("RABBITMQ_URL is not configured");
    }

    const connection = await amqp.connect(RABBITMQ_URL);
    const channel = await connection.createChannel();

    await channel.assertQueue(QUEUE_NAME, {
        durable: true
    });

    await channel.prefetch(2);

    console.log("Reliability consumer started");
    console.log("Prefetch count: 2");
    console.log("Waiting for messages...");

    const { consumerTag } = await channel.consume(
        QUEUE_NAME, async (message) => {
            if (!message) return;
            const content = message.content.toString();
            console.log("\nReceived:", content);
            console.log("Redelivered:", message.fields.redelivered);

            try {
                const event = JSON.parse(content);
                console.log("Processing:", event.id);
                await sleep(5000);
                if (event.shouldFail) {
                    throw new Error("Simulated processing failure");
                }

                console.log("Processing completed:", event.id);
                channel.ack(message);
                console.log("ACK sent:", event.id);
            } catch (error) {
                console.error("Processing failed:", error);
                channel.nack(message, false, false);
            }
        }, {
            noAck: false
        }
    );

    process.once("SIGINT", async () => {
        console.log("\nStopping consumer....");
        await channel.cancel(consumerTag);
        await channel.close();
        await connection.close();
        console.log("Consumer stopped");
        process.exit(0);
    });
}

startConsumer().catch((error) => {
    console.error("Consumer error:", error);
    process.exitCode = 1;
});