1. topic.producer.ts
   - publishEvents()
     - Check whether rabbitmq_url exists or not.
     - If it exists, then create a connection with it using <code>connect</code> library of <code>amqp</code>.
     - Create a channel using <code>createChannel()</code>.
     - Create a <code>topic</code> exchange with an exchange name and make durable as <code>true</code> with <code>assertExchange()</code>.
     - Create a array of events containing
2. topic.consumer.ts