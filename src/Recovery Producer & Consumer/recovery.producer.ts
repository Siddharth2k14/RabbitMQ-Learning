import amqp from "amqplib";

/*
30-second module header
- Role: Producer for the recovery example.
- Topology: Default exchange ("", direct AMQP default); queue "learning.recovery";
  routing key "learning.recovery"; DLX/DLQ: Not specified in this snippet.
- Payload: { id: number, task: string } for each event in the publish loop.
- Delivery/failure: durable queue, persistent JSON messages, confirm-channel waits,
  and publisher-side process failure is recorded in process.exitCode.
- Shutdown: closes the confirm channel and connection in finally after publishing.
*/

const RABBITMQ_URL = process.env.RABBITMQ_URL;
const QUEUE_NAME = "learning.recovery";

/**
 * Publishes the recovery sample events and waits for broker confirms.
 * Inputs: RABBITMQ_URL and the QUEUE_NAME/topology constants.
 * Side effects: opens RabbitMQ connections/channels and publishes four messages.
 * Failure behavior: missing configuration throws; broker/publish errors reject
 * the function and are handled by the top-level catch.
 */
async function publishMessages() {
    if (!RABBITMQ_URL) {
        throw new Error("RABBITMQ_URL is not configured");
    }

    const connection = await amqp.connect(RABBITMQ_URL);

    const channel = await connection.createConfirmChannel();

    try {
        await channel.assertQueue(QUEUE_NAME, {
            durable: true
        });

        const events = [
            { id: 201, task: "Send verification email" },
            { id: 202, task: "Create notification" },
            { id: 203, task: "Update habit streak" },
            { id: 204, task: "Generate activity report" }
        ];

        for (const event of events) {
            channel.sendToQueue(
                QUEUE_NAME,
                Buffer.from(JSON.stringify(event)),
                {
                    persistent: true,
                    contentType: "application/json"
                }
            );

            console.log("Published:", event);
        }

        await channel.waitForConfirms();

        console.log("All messages confirmed by RabbitMQ");

    } finally {
        await channel.close();
        await connection.close();
    }
}

publishMessages().catch((error) => {
    console.error("Producer error:", error);
    process.exitCode = 1;
});

/*
Watch Out / Notes
- Publishing errors can be thrown after individual sends; waitForConfirms() is
  the point that surfaces confirmation failures for the confirm channel.
- Missing RABBITMQ_URL fails before a connection is attempted.
- No exchange, routing-key, retry, or DLX policy is defined in this module;
  sendToQueue() uses the AMQP default exchange and queue name as the routing key.
*/