import amqp from "amqplib";
const RABBITMQ_URL = process.env.RABBITMQ_URL;
const EXCHANGE = "learning.fanout";
const QUEUES = [
    "learning.fanout.email",
    "learning.fanout.notification",
    "learning.fanout.whatsapp",
];

async function startConsumer() {
    if (!RABBITMQ_URL) {
        throw new Error("RABBITMQ_URL is not configured");
    }

    const connection = await amqp.connect(RABBITMQ_URL);
    const channel = await connection.createChannel();

    // Create Fanout Exchange
    await channel.assertExchange(EXCHANGE, "fanout", {
        durable: true
    });

    // Create queues and bind them to the exchange
    for (const queue of QUEUES) {
        await channel.assertQueue(queue, {
            durable: true
        });

        await channel.bindQueue(queue, EXCHANGE, "");
        console.log(`Bound ${queue} to ${EXCHANGE}`);
    }

    // Limit unack msg
    await channel.prefetch(1);

    // Consume from both queues
    const consumers: string[] = [];
    for (const queue of QUEUES) {
        const result = await channel.consume(
            queue, (message) => {
                if (!message) return;
                try {
                    const event = JSON.parse(message.content.toString());
                    console.log(`Received by ${queue}:`, event);
                    channel.ack(message);
                } catch (error) {
                    console.error("Processing failed:", error);
                    channel.nack(message, false, false);
                }
            }, {
                noAck: false // manual ack
            }
        );

        consumers.push(result.consumerTag);
    }

    console.log("Fanout consumers are running");

    process.once("SIGINT", async () => {
        console.log("\nStopping consumers....");
        for (const tag of consumers) {
            await channel.cancel(tag);
        }

        await channel.close();
        await connection.close();
        process.exit(0);
    });
}

startConsumer().catch((error) => {
    console.error("Fanout consumer error:", error);
    process.exitCode = 1;
});