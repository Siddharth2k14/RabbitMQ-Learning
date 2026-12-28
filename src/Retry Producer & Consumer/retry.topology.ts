import type { Channel } from "amqplib";

export const MAIN_EXCHANGE = "learning.retry.events";
export const MAIN_QUEUE = "learning.retry.main";
export const MAIN_ROUTING_KEY = "email.requested";

export const RETRY_EXCHANGE = "learning.retry.exchange";
export const RETRY_QUEUE = "learning.retry.delay";
export const RETRY_ROUTING_KEY = "email.retry";

export const DLQ_EXCHANGE = "learning.retry.dlx";
export const DLQ_QUEUE = "learning.retry.dead";
export const DLQ_ROUTING_KEY = "email.dead";

export const RETRY_DELAY_MS = 5000;
export const MAX_RETRIES = 3;

export async function setupRetryTopology(channel: Channel) {
    // Main Exchange
    await channel.assertExchange(MAIN_EXCHANGE, "direct", {
        durable: true
    });

    // Retry Exchange
    await channel.assertExchange(RETRY_EXCHANGE, "direct", {
        durable: true
    });

    // Dead-Letter Exchange
    await channel.assertExchange(DLQ_EXCHANGE, "direct", {
        durable: true
    });

    // Main Queue
    await channel.assertQueue(MAIN_QUEUE, {
        durable: true,
        deadLetterExchange: RETRY_EXCHANGE,
        deadLetterRoutingKey: RETRY_ROUTING_KEY
    });

    //Retry Queue
    await channel.assertQueue(RETRY_QUEUE, {
        durable: true,
        messageTtl: RETRY_DELAY_MS,
        deadLetterExchange: MAIN_EXCHANGE,
        deadLetterRoutingKey: MAIN_ROUTING_KEY
    });

    // Dead-Letter Queue
    await channel.assertQueue(DLQ_QUEUE, {
        durable: true
    });

    // Bind Queues to their exchanges
    await channel.bindQueue(MAIN_QUEUE, MAIN_EXCHANGE, MAIN_ROUTING_KEY);
    await channel.bindQueue(RETRY_QUEUE, RETRY_EXCHANGE, RETRY_ROUTING_KEY);
    await channel.bindQueue(DLQ_QUEUE, DLQ_EXCHANGE, DLQ_ROUTING_KEY);

    console.log("Retry topology initialized");
}