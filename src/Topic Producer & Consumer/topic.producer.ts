import amqp from "amqplib";

const RABBITMQ_URL = process.env.RABBITMQ_URL;
const EXCHANGE = "learning.topic";

async function publishEvents() {
    if (!RABBITMQ_URL) {
        throw new Error("RABBITMQ_URL is not configured");
    }

    const connection = await amqp.connect(RABBITMQ_URL);
    const channel = await connection.createChannel();

    await channel.assertExchange(EXCHANGE, "topic", {
        durable: true
    });

    const events = [
        {
            routingKey: "user.created",
            data: {
                event: "USER_CREATED",
                userId: "user_123"
            }
        },
        {
            routingKey: "user.updated",
            data: {
                event: "USER_UPDATED",
                userId: "user_123"
            }
        },
        {
            routingKey: "user.password.reset",
            data: {
                event: "USER_PASSWORD_RESET",
                userId: "user_123"
            }
        },
        {
            routingKey: "order.created",
            data: {
                event: "ORDER_CREATED",
                orderId: "order_456"
            }
        }
    ];

    for (const event of events) {
        channel.publish(
            EXCHANGE,
            event.routingKey,
            Buffer.from(JSON.stringify(event.data)),
            {
                persistent: true,
                contentType: "application/json"
            }
        );

        console.log("Published:", event.routingKey);
    }

    await channel.close();
    await connection.close();
}

publishEvents().catch((error) => {
    console.error("Topic producer error:", error);
    process.exitCode = 1;
});