import amqp from "amqplib";
const RABBITMQ_URL = process.env.RABBITMQ_URL;
const EXCHANGE_NAME = "learning.events";
const ROUTING_KEY = "email.welcome";

async function sendMessage() {
    // Checks whether "RABBITMQ_URL" exists or not.
    if (!RABBITMQ_URL) {
        throw new Error("RABBITMQ_URL is not configured");
    }

    // If "RABBITMQ_URL" exists, then it will create a connection with it.
    const connection = await amqp.connect(RABBITMQ_URL);

    // It will create the channel in the same connections.
    const channel = await connection.createChannel();

    console.log("Connected to RabbitMQ");

    /**
     * Declare an exchange so the producer can run independently.
     * @param exchange: EXCHANGE_NAME 
     * @param type: "direct" | "topic" | "fanout"
     */
    await channel.assertExchange(EXCHANGE_NAME, "direct", {
        durable: true
    });

    // Creates a message for the event as "WELCOME_EMAIL_REQUESTED" with custom userId & email.
    const message = {
        event: "WELCOME_EMAIL_REQUESTED",
        userId: "user_123",
        email: "student@example.com",
        timestamp: new Date().toISOString()
    };

    // Create a buffer for the same msg because channel only accepts raw bytes (Buffer).
    const messageBuffer = Buffer.from(
        JSON.stringify(message)
    );

    // Publish to exchange with a routing key
    const acceptedByClient = channel.publish(
        EXCHANGE_NAME,
        ROUTING_KEY,
        messageBuffer,
        {
            persistent: true,
            contentType: "application/json"
        }
    );

    console.log("Message published:", message);
    console.log("Client write buffer status:", acceptedByClient);

    //Closing both the channel and connection to maintain integrity.
    await channel.close();
    await connection.close();

    console.log("Producer disconnected");
}

sendMessage().catch((error) => {
    console.error("Producer error:", error);
    process.exitCode = 1;
});