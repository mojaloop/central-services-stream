
# Message Stream Library

Readme for the Message Stream Library for Mojaloop

## Message Protocol

Refer to the following Message Protocol documentation for more information on what messages can be produced and consumed by this library.

### Documentation

Refer readme.md [Message Protocol](./protocol/readme.md)

## Install

1. npm install @mojaloop/central-services-shared

## Producer

### Documentation

Refer to JSDocs for the [producer.js](./producer.js)

### Usage

Refer to the example in [examples/producer.md](./examples/producer.md)

## Consumer

### Documentation

Refer to JSDocs for the [consumer.js](./consumer.js)

### Usage

Refer to the example in [examples/consumer.md](./examples/consumer.md)

## Stopping

`disconnect()` finishes the work that has begun, and takes as long as that work does. There is no time limit: how long a process may take to stop is up to the platform it runs on.

A **consumer** stops fetching, handles every message it has already fetched, then commits and leaves the group.

- With `sync: true` the messages waiting in its queue are handled too. In flow mode that queue has no limit unless `flowMaxQueueSize` is set, so a stop can take long after a backlog.
- A handler that awaits the `disconnect()` of its own consumer never finishes, because the consumer waits for that handler.
- Reconnecting is possible at any time: `connect()` starts a new connection, the old one finishes on its own.

A **producer** waits until every queued message is delivered. If some could not be delivered (librdkafka gives up after `message.timeout.ms`), the callback gets an error. This needs `dr_cb: true` in `rdkafkaConf`.

Both emit `disconnected` when they are done. A second `disconnect()` waits for the same stop, and one that is called while connecting makes `connect()` reject.

`Util.Producer.disconnect()` closes all producers. After it `produceMessage()` throws, until `connectAll()` is called again. `Util.Consumer.disconnectAll()` stops all consumers at the same time. Both throw if a stop failed.
