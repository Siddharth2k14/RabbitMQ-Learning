import amqp from "amqplib";

/*
30-second module header
- Role: Recovering consumer/worker for a direct RabbitMQ queue.
- Topology: Default exchange ("", direct AMQP default); queue "learning.recovery";
  routing key "learning.recovery"; DLX/DLQ: Not specified in this snippet.
- Payload: JSON expected to contain fields used by the handler; it reads event.id
  for logging, but task shape is not validated. Producer contract:
  { id: number, task: string }.
- Delivery/failure: durable queue, manual ack/nack (noAck: false), prefetch 2,
  processing failures nack requeue=false. Broker loss can leave in-flight work
  unacknowledged for RabbitMQ to redeliver according to its delivery state.
- Shutdown: SIGINT/SIGTERM close the active channel and connection.
*/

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

/**
 * Calculates the capped exponential reconnect delay.
 * Inputs: reconnectAttempts, INITIAL_RECONNECT_DELAY, and MAX_RECONNECT_DELAY.
 * External side effects: none.
 */
function getReconnectDelay(): number {
    return Math.min(
        INITIAL_RECONNECT_DELAY*Math.pow(2, reconnectAttempts),
        MAX_RECONNECT_DELAY
    );
}

/**
 * Schedules one reconnect unless shutdown or a timer is already pending.
 * Side effects: logs the delay and registers a timer that starts the consumer.
 * Failure behavior: timer-started startup errors are handled within startConsumer.
 */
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

/**
 * Establishes RabbitMQ state and registers the queue consumer.
 * Inputs: RABBITMQ_URL and the queue/prefetch constants.
 * Side effects: opens/retains connection/channel state, asserts topology,
 * registers consumers, and logs broker lifecycle.
 * Failure behavior: startup errors close partial connection state and schedule
 * reconnect; missing RABBITMQ_URL is logged and no reconnect is scheduled here.
 */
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
        // WHY: Limit in-flight deliveries so one worker does not hoard the queue.
        await channel.prefetch(PREFETCH_COUNT);

        // WHY: Manual acknowledgement makes processing completion explicit.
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

/**
 * Stops consumer activity for SIGINT/SIGTERM.
 * Side effects: closes the active channel and connection, logs shutdown, exits 0.
 * Failure behavior: close errors are logged, and shutdown still proceeds to exit.
 * Edge case: repeated shutdown calls return via the shuttingDown guard.
 */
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

/*
Watch Out / Notes
- The missing-env log says "RABBIT_URL" even though RABBITMQ_URL is checked.
- startConsumer catches startup failures and schedules reconnect, but a timer
  callback can run while shutdown begins; shuttingDown is checked before retry.
- JSON is parsed without a shape/type check, and processing or ack/nack failures
  are not all handled uniformly.
- Poison or processing-failed messages are nacked requeue=false; with no DLX/DLQ
  specified in this snippet, the broker behavior for such messages is unspecified.
- gracefulShutdown closes the channel before the connection, but does not cancel
  the consumer first; amqplib channel.cancel() would require consumerTag state.
- In gracefulShutdown, if channel.close() throws, connection.close() is skipped
  because both closes are inside the same try/catch.
- There is no explicit reset of reconnectAttempts on broker close; reset happens
  only after successful setup, and startup retries can remain backoff-limited.
*/