# Rabbit Common (src) — Usage Guide

This document explains how to use the common RabbitMQ helper components provided in src/main/java/rabbit/rabbit_common_spring/base. It covers the main classes, how to set them up, example usage for publishing and consuming messages, and some operational notes (error handling, retries, and logging/tracing).

## Overview

The common library provides lightweight helpers for interacting with RabbitMQ:
- RabbitConnectionManager — manage a shared Connection to RabbitMQ.
- DirectPublisher — helper to publish persistent messages to a direct exchange.
- DirectConsumer — helper to consume messages from a queue bound to a direct exchange.
- MQMessage — wrapper used for messages (contains at least requestId, payload, retryCount).
- JsonSerializer — serialize/deserialize message payload and MQMessage.
- MessageHandler<T> — functional interface to handle message payloads.
- LoggerUtils — project logging helper used throughout the library.

Use these building blocks to implement producers and consumers with consistent behavior.

## Setup

1. Initialize connection config before using publishers or consumers:

   - Create an instance of `RabbitConnection` with host, port, username, and password (must provide getters used by RabbitConnectionManager).
   - Call:
     RabbitConnectionManager.init(yourRabbitConnection);

   This must be done once during application startup.

2. Ensure logging is configured in your application. The codebase uses `ecom.log.utils.LoggerUtils`. Configure your logging backend (logback/log4j/etc.) so logs include at least timestamp, level, logger, and (preferably) a correlation id (requestId/traceId).

## Dependencies (Maven & Gradle)

Below are example dependency snippets you can add to your build to support the common components. Replace versions with the ones appropriate for your project, and replace the placeholder `ecom-log-utils` dependency with your actual logging utility artifact if available.

Maven (pom.xml) example:

```xml
<!-- RabbitMQ client -->
<dependency>
  <groupId>com.rabbitmq</groupId>
  <artifactId>amqp-client</artifactId>
  <version>5.16.0</version>
</dependency>

<!-- Jackson for JSON serialization -->
<dependency>
  <groupId>com.fasterxml.jackson.core</groupId>
  <artifactId>jackson-databind</artifactId>
  <version>2.15.2</version>
</dependency>

<!-- SLF4J API and Logback implementation -->
<dependency>
  <groupId>org.slf4j</groupId>
  <artifactId>slf4j-api</artifactId>
  <version>2.0.7</version>
</dependency>
<dependency>
  <groupId>ch.qos.logback</groupId>
  <artifactId>logback-classic</artifactId>
  <version>1.4.8</version>
</dependency>

<!-- Placeholder for LoggerUtils implementation (replace with actual artifact) -->
<dependency>
  <groupId>com.example</groupId>
  <artifactId>ecom-log-utils</artifactId>
  <version>1.0.0</version>
</dependency>
```

Gradle (Groovy) example:

```gradle
dependencies {
    // RabbitMQ client
    implementation 'com.rabbitmq:amqp-client:5.16.0'

    // Jackson for JSON
    implementation 'com.fasterxml.jackson.core:jackson-databind:2.15.2'

    // SLF4J and Logback
    implementation 'org.slf4j:slf4j-api:2.0.7'
    implementation 'ch.qos.logback:logback-classic:1.4.8'

    // Placeholder for LoggerUtils implementation (replace with actual artifact)
    implementation 'com.example:ecom-log-utils:1.0.0'
}
```

Gradle (Kotlin DSL) example:

```kotlin
dependencies {
    implementation("com.rabbitmq:amqp-client:5.16.0")
    implementation("com.fasterxml.jackson.core:jackson-databind:2.15.2")
    implementation("org.slf4j:slf4j-api:2.0.7")
    implementation("ch.qos.logback:logback-classic:1.4.8")
    implementation("com.example:ecom-log-utils:1.0.0") // replace as needed
}
```

Notes:
- The `ecom-log-utils` artifact is a placeholder because the repo references `ecom.log.utils.LoggerUtils`. If your project already provides this class, you do not need to add an extra dependency. Otherwise, add the artifact that contains your logging utilities or change code to use your project's logging helper.
- Verify compatibility of library versions with your project and update versions accordingly.

## Publishing messages

DirectPublisher is constructed with an exchange name. Use one of the publish overloads:

- publish(String routingKey, T payload)
- publish(String requestId, String routingKey, T payload)

Best practices:
- Always pass a `requestId` when available. If you don't have one, create a UUID and pass it to `publish(...)` so logs and consumer processing can be correlated end-to-end.
- Keep payload size reasonable. If payloads are large or contain sensitive data, consider logging only a truncated or hashed form in production.

Example:

import java.util.UUID;

DirectPublisher publisher = new DirectPublisher("my.exchange");

// Option A: Provide requestId
String requestId = UUID.randomUUID().toString();
publisher.publish(requestId, "my.routing.key", myPayload);

// Option B: If you call the overload without requestId, ensure you track correlation elsewhere
publisher.publish("my.routing.key", myPayload);

What the library logs (by default):
- Start and end of publish
- Exchange name, routing key
- Payload serialized as JSON (careful with sensitive/large payloads)
- On exception: error with exception object (stack trace) — verify this in your logging backend

## Consuming messages

DirectConsumer<T> requires:
- exchangeName
- queueName
- routingKey
- payloadClass (Class<T>)
- handler (MessageHandler<T>)
- maxRetry (int)

It will:
- declare exchange and queue (durable)
- bind queue -> exchange with routing key
- basicQos(1)
- start consuming messages and call your handler

Example:

MessageHandler<MyPayload> handler = payload -> {
    // process payload
    // throw exception to trigger retry logic if needed
};

DirectConsumer<MyPayload> consumer = new DirectConsumer<>(
    "my.exchange",
    "my.queue",
    "my.routing.key",
    MyPayload.class,
    handler,
    3 // maxRetry
);

consumer.start();

Important notes:
- The consumer will deserialize the message body into an MQMessage<T> using JsonSerializer. MQMessage is expected to contain a requestId and payload.
- If deserialization fails, the consumer code currently logs the error and rejects the message (basicReject).
- Before using fields on MQMessage (like getPayload(), getRequestId(), getRetryCount()), ensure the message object is non-null. The provided consumer implementation returns null for invalid messages — consider protecting further code against null to avoid NPEs.
- The consumer ack / nack / reject behavior:
  - On successful processing: basicAck
  - On exception:
    - If retryCount >= maxRetry: basicReject (remove from queue)
    - Else: basicNack requeue (basicNack with requeue=true) for retry

## Error handling & retries

- The consumer reads retryCount from the MQMessage. Make sure your publisher and any retry increment logic populate and update this field appropriately.
- If a message cannot be deserialized, the consumer rejects the message (no retry).
- If the handler throws, the library uses retryCount and maxRetry to decide whether to reject or nack for retry.

## Logging and traceability recommendations

To make tracing reliable end-to-end, follow these practices:

1. Correlation ID (requestId)
   - Publisher: always set or generate a requestId and include it in MQMessage. Avoid leaving requestId null.
   - Consumer: read requestId from MQMessage and, if possible, put it into MDC (if your logging framework supports MDC). This ensures all logs during processing include the correlation id.

2. Structured logging / fields
   - Include the following fields in important logs: requestId, exchangeName, routingKey, queueName, deliveryTag, retryCount, consumerTag.
   - Log exception objects (not just e.getMessage()) for ERROR-level logs so stack traces are available.

3. Payload handling
   - Avoid logging full payloads in production. Use truncation or hashing for large or sensitive content. Provide a debug mode to log full payload if needed.

4. RabbitConnectionManager
   - Ensure that when connection errors occur, logs include host and port (do not log credentials) and include the exception stack trace for root cause analysis.

## Threading & lifecycle

- DirectConsumer uses the RabbitMQ client to start consumers; it runs callbacks on client threads. Ensure your MessageHandler implementation is thread-safe if multiple consumer threads are used.
- Graceful shutdown: implement application shutdown hooks to close connections or let the JVM exit if that is acceptable.

## Extending / Customizing

- If you need additional fields in logs or different retry semantics, consider:
  - Wrapping or extending DirectPublisher/DirectConsumer.
  - Modifying MQMessage structure to include additional metadata.
  - Implementing MDC population and removing MDC at the start and end of message processing.

## Quick checklist for integration

- [ ] Call RabbitConnectionManager.init(...) on startup with valid RabbitConnection.
- [ ] Configure logging backend to include correlation id (MDC) and exception stack traces.
- [ ] Ensure publisher always provides or generates a requestId.
- [ ] Add null checks around message deserialization results if you customize consumer behavior.
- [ ] Test deserialization failure, handler exception (retry), and connection failure cases to verify logs and behavior.

## Contact / Notes

This library expects a few support classes (RabbitConnection, MQMessage, JsonSerializer, MessageHandler) and a LoggerUtils implementation to be available in the project. Review those classes to adjust the behavior (serialization format, MQMessage fields, logging format) according to your needs.

If you want, I can:
- produce code patches to apply safer null-checks, auto-generate requestId in publisher, and add richer logs to RabbitConnectionManager/DirectConsumer/DirectPublisher, or
- produce a logback.xml JSON configuration example to enhance structured logging and traceability.