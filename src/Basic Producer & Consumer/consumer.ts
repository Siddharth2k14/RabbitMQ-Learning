import amqp from "amqplib";

/**
 * 30-second module header
 * Role: Consumer/worker for welcome-email events.
 * Topology: Exchange learning.events (direct, durable); queue learning.hello (durable);
 *           binding routing key email.welcome; DLX/DLQ: not specified in this snippet.
 * Payload: expected JSON object with fields expected by this consumer; code does not
 *          validate or require specific fields; logged payload shape is not specified.
 * Delivery: manual ack (noAck:false), prefetch(1), malformed/handler JSON parse failures
 *           nack with requeue=false. No requeue policy for other failures is specified.
 * Failure/shutdown: startup/configuration/connect/topology/consume failures reach the
 *                   top-level catch, set process.exitCode=1; SIGINT cancels/ closes resources.
 *                   SIGTERM cleanup: not implemented.
 */
const RABBITMQ_URL = process.env.RABBITMQ_URL;
const QUEUE_NAME = "learning.hello";
const ROUTING_KEY = "email.welcome";
const EXCHANGE_NAME = "learning.events";

/**
 * Establishes topology and starts a manual-ack consumer.
 * Inputs: RABBITMQ_URL and the module constants.
 * Side effects: opens AMQP connection/channel, declares exchange and queue, binds queue,
 *               consumes messages, logs, and acknowledges/nacks deliveries. SIGINT cancels
 *               the consumer and closes channel/connection.
 * Failure/edge behavior: missing RABBITMQ_URL or AMQP startup/topology/consume errors reject
 *                        and are handled by startConsumer().catch. Invalid JSON or processing
 *                        exceptions enter the callback catch and nack without requeue.
 */
async function startConsumer() {
    // WHY: fail before attempting broker I/O when the required configuration is absent.
    if (!RABBITMQ_URL) {
        throw new Error("RABBITMQ_URL is not configured");
    }

    const connection = await amqp.connect(RABBITMQ_URL);
    console.log("Connected to RabbitMQ");

    const channel = await connection.createChannel();
    console.log("Channel created");

    await channel.assertExchange(EXCHANGE_NAME, "direct", {
        durable: true
    });

    await channel.assertQueue(QUEUE_NAME, {
        durable: true
    });

    await channel.bindQueue(
        QUEUE_NAME,
        EXCHANGE_NAME,
        ROUTING_KEY
    );

    console.log("Exchange:", EXCHANGE_NAME);
    console.log("Queue:", QUEUE_NAME);
    console.log("Binding:", ROUTING_KEY);

    // WHY: prefetch(1) limits one outstanding unacknowledged delivery per channel,
    //      providing backpressure instead of allowing a worker to receive a full backlog.
    await channel.prefetch(1);
    console.log(`Waiting for message....`);

    // WHY: noAck:false requires explicit ack/nack, making delivery outcomes visible to the broker.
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
            noAck: false
        }
    );

    process.once("SIGINT", async () => {
        console.log("\nShutting down consumer....");
        // WHY: cancel delivery before closing resources so the channel is no longer receiving
        //      deliveries while shutdown closes it and the connection.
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