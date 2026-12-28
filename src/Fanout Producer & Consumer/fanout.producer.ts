import amqp from "amqplib";
const RABBITMQ_URL = process.env.RABBITMQ_URL;
const EXCHANGE = "learning.fanout";

async function publishEvent() {
    if (!RABBITMQ_URL) {
        throw new Error("RABBITMQ_URL is not configured");
    }

    const connection = await amqp.connect(RABBITMQ_URL);
    const channel = await connection.createChannel();

    await channel.assertExchange(EXCHANGE, "fanout", {
        durable: true
    });

    const event = {
        event: "USER_REGISTERED",
        userId: "user_123",
        email: "student@example.com",
        timeStamp: new Date().toISOString()
    };

    const message = Buffer.from(JSON.stringify(event));
    channel.publish(EXCHANGE, "", message, {
        persistent: true,
        contentType: "application/json"
    });

    console.log("Publisher Fanout event:", event);
    await channel.close();
    await connection.close();
}

publishEvent().catch((error) => {
    console.error("Fanout producer error:", error);
    process.exitCode = 1;
});