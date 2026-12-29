import type { Channel } from "amqplib";

/**
 * 30-second module header — Role: topology setup.
 * Exchanges: learning.retry.events (direct), learning.retry.exchange (direct), learning.retry.dlx (direct).
 * Queues: learning.retry.main, learning.retry.delay (TTL 5000 ms), learning.retry.dead.
 * Routing keys: email.requested, email.retry, email.dead.
 * Main queue retry/DLX: learning.retry.exchange/email.retry; retry queue DLX: learning.retry.events/email.requested;
 * DLQ queue binding: learning.retry.dlx/email.dead.
 * Failure semantics: topology declarations and bindings only; ack/nack/requeue are owned by consumers.
 * Graceful shutdown: none in this module.
 */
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

/**
 * Declares the retry exchanges, queues, TTL, dead-letter routes, and queue bindings.
 * Inputs: an open AMQP Channel.
 * Side effects: broker topology declarations/bindings and a console log.
 * Failure behavior: any assertion or binding failure rejects; callers decide how to handle it.
 */
export async function setupRetryTopology(channel: Channel) {
    // Durable declarations preserve these routes across broker restarts.
    await channel.assertExchange(MAIN_EXCHANGE, "direct", {
        durable: true
    });

    await channel.assertExchange(RETRY_EXCHANGE, "direct", {
        durable: true
    });

    await channel.assertExchange(DLQ_EXCHANGE, "direct", {
        durable: true
    });

    // A rejected main-queue delivery with requeue=false is routed to the retry exchange.
    await channel.assertQueue(MAIN_QUEUE, {
        durable: true,
        deadLetterExchange: RETRY_EXCHANGE,
        deadLetterRoutingKey: RETRY_ROUTING_KEY
    });

    // The delay queue expires to the main exchange, creating the retry loop.
    await channel.assertQueue(RETRY_QUEUE, {
        durable: true,
        messageTtl: RETRY_DELAY_MS,
        deadLetterExchange: MAIN_EXCHANGE,
        deadLetterRoutingKey: MAIN_ROUTING_KEY
    });

    await channel.assertQueue(DLQ_QUEUE, {
        durable: true
    });

    // Routes are pinned to explicit direct-exchange bindings rather than defaults.
    await channel.bindQueue(MAIN_QUEUE, MAIN_EXCHANGE, MAIN_ROUTING_KEY);
    await channel.bindQueue(RETRY_QUEUE, RETRY_EXCHANGE, RETRY_ROUTING_KEY);
    await channel.bindQueue(DLQ_QUEUE, DLQ_EXCHANGE, DLQ_ROUTING_KEY);

    console.log("Retry topology initialized");
}