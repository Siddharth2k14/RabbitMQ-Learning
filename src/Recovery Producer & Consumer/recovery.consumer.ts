import amqp from "amqplib";

const RABBITMQ_URL = process.env.RABBITMQ_URL;
const QUEUE_NAME = "learning.recovery";
const PREFETCH_COUNT = 2;
const INITIAL_RECONNECT_DELAY = 1000;
const MAX_RECONNECT_DELAY = 30000;

let shuttingDown = false;
let reconnectScheduled = false;
let reconnectAttempts = 0;
let activeConnection: Awaited<ReturnType<typeof amqp.connect>> | null = null;
let activeChannel: amqp.Channel | null = null;

function getReconnectDelay(): number {
    return Math.min(
        INITIAL_RECONNECT_DELAY*Math.pow(2, reconnectAttempts),
        MAX_RECONNECT_DELAY
    );
}

function scheduleReconnect() {
    if (shuttingDown || reconnectScheduled) {
        return;
    }

    reconnectScheduled = true;
    const delay = getReconnectDelay();
    console.log(`Reconnecting in ${delay/1000} seconds`);

    setTimeout( async () => {
        reconnectScheduled = false;
        reconnectAttempts++;

        await startConsumer();
    }, delay);
}

async function startConsumer() {
    if (shuttingDown) return;

    if (!RABBITMQ_URL) {
        console.error("RABBIT_URL is not configured");
        return;
    }

    try {
        console.log("Connecting to RabbitMQ");
        const connection = await amqp.connect(RABBITMQ_URL);
        activeConnection = connection;

        // Detect connection errors.
        connection.on("error", (error) => {
            console.error("RabbitMQ connection error:", error.message);
        });

        // The close event triggers recovery
        connection.once("close", () => {
            console.error("RabbitMQ connection closed");
            activeConnection = null;
            activeChannel = null;
            scheduleReconnect();
        });

        const channel = await connection.createChannel();
        activeChannel = channel;
        channel.on("error", (error) => {
            console.error("RabbitMQ channel error:", error.message);
        });

        channel.once("close", () => {
            console.error("RabbitMQ channel closed");
        })

        //Recreate queue topology after reconnecting.
        await channel.assertQueue(QUEUE_NAME, {
            durable: true
        });
        await channel.prefetch(PREFETCH_COUNT);

        const { consumerTag } = await channel.consume(QUEUE_NAME, async (message) => {
            if (!message) return;

            try {
                const event = JSON.parse(message.content.toString());
                console.log("Received:", event);

                //Simulate processing
                await new Promise((resolve) => setTimeout(resolve, 2000));

                // Do not Ack using a channel that has closed.
                if (!channel.connection) return;

                channel.ack(message);
                console.log("ACK:", event.id);
            } catch (error) {
                console.error("Processing failed:", error);

                // A channel may have closed while processing. In that case, RabbitMQ handles unacknowledges messages when the connection disappears.

                if (activeChannel === channel) {
                    try{
                        channel.nack(message, false, false);
                    } catch (nackError) {
                        console.error("Could not NACK message:", nackError);
                    } 
                }
            }
        }, {
            noAck: false
        });

        console.log("Consumer registered:", consumerTag);

        // Reset backoff after successful setup.
        reconnectAttempts = 0;

        console.log("RabbitMQ connection established");
        console.log("Waiting for messages...");
    } catch (error) {
        console.error("RabbitMQ startup failed:", error);

        // Close any partially established connection.
        const connection = activeConnection;

        activeConnection = null;
        activeChannel = null;

        if (connection) {
            try {
                await connection.close();
            } catch {
                // Connection may already be closed.
            }
        }

        scheduleReconnect();
    }
}

async function gracefulShutdown() {
    if (shuttingDown) return;
    shuttingDown = true;
    console.log("\nGraceful shutdown initiated");

    const channel = activeChannel;
    const connection = activeConnection;

    activeChannel = null;
    activeConnection = null;

    try {
        if (channel) {
            await channel.close();
        }

        if (connection) {
            await connection.close();
        }

        console.log("RabbitMQ connections closed safely");

    } catch (error) {
        console.error("Shutdown error:", error);
    }

    process.exit(0);
}

process.once("SIGINT", gracefulShutdown);
process.once("SIGTERM", gracefulShutdown);

startConsumer();