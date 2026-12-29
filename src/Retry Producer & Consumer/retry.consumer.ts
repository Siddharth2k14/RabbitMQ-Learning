import amqp, { type ConsumeMessage } from "amqplib";
import { DLQ_EXCHANGE, DLQ_ROUTING_KEY, MAIN_QUEUE, MAX_RETRIES, setupRetryTopology } from "./retry.topology";

/**
 * 30-second module header — Role: retry consumer/worker.
 * Exchange/queue/routing key: learning.retry.events (direct) -> learning.retry.main via email.requested.
 * Retry/DLX/DLQ: main -> learning.retry.exchange/email.retry -> learning.retry.delay (5 s TTL) ->
 * learning.retry.events/email.requested; exhausted deliveries are published to learning.retry.dlx/email.dead
 * and learning.retry.dead.
 * Payload: { id: string, event: string, email: string, failuresBeforeSuccess: number };
 * JSON shape is not validated beyond field use.
 * Delivery/failure semantics: prefetch(1), noAck:false, ack on success/DLQ handoff,
 * nack(requeue=false) for retry, and nack(requeue=true) if DLQ publish fails.
 * Shutdown: SIGINT cancels, closes channels/connection, then exits; SIGTERM is not handled.
 * Environment: RABBITMQ_URL. Credentials must be supplied externally and must not be documented verbatim.
 */
const RABBITMQ_URL = process.env.RABBITMQ_URL;

/**
 * Reads the broker's main-queue x-death count from the message headers.
 * Inputs: one ConsumeMessage.
 * Side effects: none.
 * Failure/edge behavior: missing/non-array headers or no matching main-queue entry returns 0;
 * non-numeric counts are converted via Number (which may yield NaN).
 */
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

/**
 * Starts the retry worker, consuming one delivery at a time and publishing terminal failures to DLQ.
 * Inputs: RABBITMQ_URL.
 * Side effects: AMQP connections/channels, topology setup, broker ack/nack/publish operations, logs.
 * Failure behavior: missing URL/setup/start errors reject to startConsumer().catch and set process.exitCode;
 * JSON.parse occurs outside the processing try/catch, malformed JSON is not converted to nack/DLQ by this function.
 */
async function startConsumer() {
    if (!RABBITMQ_URL) {
        throw new Error("RABBITMQ_URL is not configured");
    }

    const connection = await amqp.connect(RABBITMQ_URL);
    const channel = await connection.createChannel();
    const confirmChannel = await connection.createConfirmChannel();

    await setupRetryTopology(channel);
    // One in-flight delivery prevents this worker from fetching ahead while handling is slow/failing.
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
                // Routing to the queue's DLX with requeue=false avoids rebroadcasting it directly.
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
                    // Return the original to the main queue for another attempt rather than dropping it.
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