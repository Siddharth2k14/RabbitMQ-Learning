import amqp from "amqplib";
const RABBITMQ_URL = process.env.RABBITMQ_URL;
const EXCHANGE = "learning.topic";
const QUEUE_BINDINGS = [
    {
        queue: "learning.user-events",
        pattern: "user.*"
    },
    {
        queue: "learning.user-audit",
        pattern: "user.#"
    },
    {
        queue: "learning.all-events",
        pattern: "#"
    },
    {
        queue: "learning.order-events",
        pattern: "order.#"
    }
];

async function startConsumer() {
    if (!RABBITMQ_URL) {
        throw new Error("RabbitMQ_URL is not configured");
    }

    const connection = await amqp.connect(RABBITMQ_URL);
    const channel = await connection.createConfirmChannel();

    // Create Topic Exchange
    await channel.assertExchange(EXCHANGE, "topic", {
        durable: true
    });

    // Create queues and bindings
    for (const item of QUEUE_BINDINGS) {
        await channel.assertQueue(item.queue, {
            durable: true
        });

        await channel.bindQueue(item.queue, EXCHANGE, item.pattern);
        console.log(`${item.queue} bound with ${item.pattern}`);
    }

    await channel.prefetch(1);

    // Consume from every queue
    const consumerTags: string[] = [];

    for (const item of QUEUE_BINDINGS) {
        const result = await channel.consume(item.queue, (message) => {
            if (!message) return;
            try {
                const event = JSON.parse(message.content.toString());
                console.log("\n--------------------");
                console.log("Queue:", item.queue);
                console.log("Routing key:", message.fields.routingKey);
                console.log("Event:", event);

                channel.ack(message);
            } catch (error) {
                console.error("Processing failed:", error);
                channel.nack(message, false, false);
            }
        }, {
            noAck: false // manual ack
        });

        consumerTags.push(result.consumerTag);
    }

    process.once("SIGINT", async () => {
        console.log("\nStopping consumers...");

        for (const tag of consumerTags) {
            await channel.cancel(tag);
        }

        await channel.close();
        await connection.close();

        process.exit(0);
    });
}

startConsumer().catch((error) => {
    console.error("Topic consumer error:", error);
    process.exitCode = 1;
});