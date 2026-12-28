import amqp, { type ConsumeMessage } from "amqplib";
import { DLQ_EXCHANGE, DLQ_ROUTING_KEY, MAIN_QUEUE, MAX_RETRIES, setupRetryTopology } from "./retry.topology";

const RABBITMQ_URL = process.env.RABBITMQ_URL;

function getRetryCount(message: ConsumeMessage): number {
    const deaths = message.properties.headers?.["x-death"];
    if (!Array.isArray(deaths)) {
        return 0;
    }

    const mainQueueDeath = deaths.find(
        (entry: {
            queue?: string
        }) => entry.queue === MAIN_QUEUE
    );

    return Number(mainQueueDeath?.count ?? 0);
}

async function startConsumer() {
    if (!RABBITMQ_URL) {
        throw new Error("RABBITMQ_URL is not configured");
    }

    const connection = await amqp.connect(RABBITMQ_URL);
    const channel = await connection.createChannel();
    const confirmChannel = await connection.createConfirmChannel();

    await setupRetryTopology(channel);
    await channel.prefetch(1);

    console.log("Retry consumer started");
    console.log(`Maximum retries: ${MAX_RETRIES}`);

    const { consumerTag } = await channel.consume(MAIN_QUEUE, async (message) => {
        if (!message) return;

        const event = JSON.parse(message.content.toString());
        const previousRetries = getRetryCount(message);
        const currentAttempt = previousRetries + 1;

        console.log("\n-----------------------------");
        console.log("Event:", event);
        console.log("Attempt:", currentAttempt);
        console.log("Previous retries:", previousRetries);

        try {
            if (currentAttempt <= event.failuresBeforeSuccess) {
                throw new Error("Simulated temporary failure");
            }
            
            console.log("Processing successful:", event.id);
            channel.ack(message);
            console.log("ACK sent");
        } catch (error) {
            const errorMessage = error instanceof Error ? error.message : "Unknown processing error";
            console.error("Processing failed:", errorMessage);

            if (previousRetries < MAX_RETRIES) {
                console.log("Sending message to retry queue");
                channel.nack(message, false, false);
            } else {
                console.log("Maximum retries exhausted");
                console.log("Sending message to DLQ");

                try {
                    confirmChannel.publish(DLQ_EXCHANGE, DLQ_ROUTING_KEY, message.content, {
                        persistent: true,
                        contentType: message.properties.contentType,
                        headers: {
                            ...message.properties.headers,
                            "x-final-error": errorMessage
                        },
                        messageId: message.properties.messageId,
                        correlationId: message.properties.correlationId
                    });

                    await confirmChannel.waitForConfirms();
                    channel.ack(message);
                    console.log("Message moved to DLQ");
                } catch (publishError) {
                    console.error("DLQ publishing failed:", publishError);
                    channel.nack(message, false, true);
                }
            }
        }
    }, {
        noAck: false
    });

    process.once("SIGINT", async () => {
        console.log("\nStopping retry consumer...");

        await channel.cancel(consumerTag);

        await channel.close();
        await confirmChannel.close();
        await connection.close();

        console.log("Retry consumer stopped");
        process.exit(0);
    });
}

startConsumer().catch((error) => {
    console.error("Retry consumer error:", error);
    process.exitCode = 1;
});