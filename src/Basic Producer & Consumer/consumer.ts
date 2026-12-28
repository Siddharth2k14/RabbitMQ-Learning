import amqp from "amqplib";
const RABBITMQ_URL = process.env.RABBITMQ_URL;
const QUEUE_NAME = "learning.hello";
const ROUTING_KEY = "email.welcome";
const EXCHANGE_NAME = "learning.events";

async function startConsumer() {
    if (!RABBITMQ_URL) {
        throw new Error("RABBITMQ_URL is not configured");
    }

    // Establish connection with RabbitMQ
    const connection = await amqp.connect(RABBITMQ_URL);
    console.log("Connected to RabbitMQ");

    // Create a channel
    const channel = await connection.createChannel();
    console.log("Channel created");

    // Declare a direct exchange
    await channel.assertExchange(EXCHANGE_NAME, "direct", {
        durable: true
    });

    // Ensure that the queue exists
    await channel.assertQueue(QUEUE_NAME, {
        durable: true
    });

    // Bind queue to exchange using a routing key
    await channel.bindQueue(
        QUEUE_NAME,
        EXCHANGE_NAME,
        ROUTING_KEY
    );

    console.log("Exchange:", EXCHANGE_NAME);
    console.log("Queue:", QUEUE_NAME);
    console.log("Binding:", ROUTING_KEY);

    // Process one unack msg at a time
    await channel.prefetch(1);
    console.log(`Waiting for message....`);

    // Start consuming message
    const { consumerTag } = await channel.consume(
        QUEUE_NAME, (message) => {
            if (!message) return;
            try {
                const content = JSON.parse(message.content.toString());
                console.log("Received event:", content);
                console.log("Routing Key:", message.fields.routingKey);

                channel.ack(message);
            } catch (error) {
                console.error("Message processing failed:", error);

                channel.nack(message, false, false);
            }
        }, {
            noAck: false // manual ack
        }
    );

    // 6. Graceful shutdown
    process.once("SIGINT", async () => {
        console.log("\nShutting down consumer....");
        await channel.cancel(consumerTag);
        await channel.close();
        await connection.close();

        console.log("Consumer disconnected");
        process.exit(0);
    });
}

startConsumer().catch((error) => {
    console.error("Consumer error:", error);
    process.exitCode = 1;
});