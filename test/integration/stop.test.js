/*****
 License
 --------------
 Copyright © 2020-2026 Mojaloop Foundation
 The Mojaloop files are made available by the Mojaloop Foundation under the Apache License, Version 2.0 (the "License") and you may not use these files except in compliance with the License. You may obtain a copy of the License at

 http://www.apache.org/licenses/LICENSE-2.0

 Unless required by applicable law or agreed to in writing, the Mojaloop files are distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the specific language governing permissions and limitations under the License.

 Contributors
 --------------
 This is the official list of the Mojaloop project contributors for this file.
 Names of the original copyright holders (individuals or organizations)
 should be listed with a '*' in the first column. People who have
 contributed from an organization can be listed under the organization
 that actually holds the copyright for their contributions (see the
 Mojaloop Foundation for an example). Those individuals should have
 their names indented and be marked with a '-'. Email address can be added
 optionally within square brackets <email>.

 * Mojaloop Foundation
 - Yevhen Kyriukha <kirgene@gmail.com>

 --------------
 ******/

'use strict'

const { randomUUID } = require('node:crypto')
const { setTimeout: sleep } = require('node:timers/promises')
const Test = require('tapes')(require('tape'))
const RdKafka = require('node-rdkafka')
const { Kafka: { Consumer, Producer }, Util } = require('../../src')

const BROKER = process.env.KAFKA_BROKER || 'localhost:19092'
const { flow, poll, recursive } = Consumer.ENUMS.CONSUMER_MODES
const MODES = Object.entries({ flow, poll, recursive })

const createTopic = async () => {
  const topic = `stop-${randomUUID()}`
  const admin = RdKafka.AdminClient.create({ 'metadata.broker.list': BROKER })
  await new Promise((resolve, reject) => {
    admin.createTopic({ topic, num_partitions: 1, replication_factor: 1 }, err => err ? reject(err) : resolve())
  })
  admin.disconnect()
  return topic
}

const createConsumer = (topic, options, rdkafkaConf) => new Consumer([topic], {
  options: { batchSize: 1, pollFrequency: 10, recursiveTimeout: 100, consumeTimeout: 1000, consumeLoopTimeoutDelay: 1, messageCharset: 'utf8', messageAsJSON: true, sync: true, ...options },
  rdkafkaConf: { 'group.id': topic, 'metadata.broker.list': BROKER, ...rdkafkaConf },
  topicConf: { 'auto.offset.reset': 'earliest' }
})

const producerConfig = (options) => ({
  options: { pollIntervalMs: 50, messageCharset: 'utf8', ...options },
  rdkafkaConf: { 'metadata.broker.list': BROKER, 'linger.ms': 100, dr_cb: true }
})

const message = (i) => ({ content: { i }, from: 'a', to: 'b', id: `${i}`, type: 'application/json', metadata: {} })

const stop = (client) => new Promise((resolve, reject) => client.disconnect(err => err ? reject(err) : resolve()))

const send = async (topic, count) => {
  const producer = new Producer(producerConfig())
  await producer.connect()
  for (let i = 0; i < count; i++) await producer.sendMessage(message(i), { topicName: topic, key: 'key' })
  await stop(producer)
}

const withClient = async (topic, ask) => {
  const client = new RdKafka.KafkaConsumer({ 'metadata.broker.list': BROKER, 'group.id': topic, 'enable.auto.commit': false }, {})
  await new Promise((resolve, reject) => client.connect({}, err => err ? reject(err) : resolve()))
  const answer = await new Promise((resolve, reject) => ask(client, (err, result) => err ? reject(err) : resolve(result)))
  await new Promise(resolve => client.disconnect(resolve))
  return answer
}

const committedOffset = async (topic) => {
  const [{ offset }] = await withClient(topic, (client, cb) => client.committed([{ topic, partition: 0 }], 5000, cb))
  return offset ?? 0
}

const messagesIn = async (topic) => {
  const { highOffset } = await withClient(topic, (client, cb) => client.queryWatermarkOffsets(topic, 0, 5000, cb))
  return highOffset
}

Test('Stop with a real broker', (stopTests) => {
  for (const [name, mode] of MODES) {
    for (const sync of [true, false]) {
      stopTests.test(`${name}, sync ${sync} - under steady traffic, every message taken is handled once`, async (assert) => {
        const topic = await createTopic()
        const producer = new Producer(producerConfig())
        await producer.connect()
        let sent = 0
        const traffic = setInterval(() => {
          for (let i = 0; i < 20; i++) producer.sendMessage(message(sent++), { topicName: topic, key: 'key' })
        }, 2)

        const handled = []
        for (let round = 0; round < 3; round++) {
          const consumer = createConsumer(topic, { mode, sync, batchSize: 10 })
          await consumer.connect()
          consumer.consume(async (_err, messages) => {
            await sleep(1)
            handled.push(...[messages].flat().map(({ offset }) => offset))
          })
          const before = handled.length
          while (handled.length === before) await sleep(5)
          await sleep(100 + 20 * round)
          await stop(consumer)
          const taken = await committedOffset(topic)
          assert.equal(new Set(handled).size, taken, `stop ${round + 1}: ${taken} messages committed, all of them handled`)
          assert.equal(handled.length, taken, 'and none twice')
        }
        clearInterval(traffic)
        await stop(producer)
        assert.end()
      })
    }

    stopTests.test(`${name} - finishes while it is still joining the group`, async (assert) => {
      const topic = await createTopic()
      await send(topic, 20)
      const stops = [0, 2, 5, 10, 20].map(async (delay) => {
        const consumer = createConsumer(topic, { mode }, { 'group.id': `${topic}-${delay}` })
        await consumer.connect()
        consumer.consume(async () => {})
        await sleep(delay)
        await stop(consumer)
      })
      await Promise.all(stops)
      assert.pass(`${stops.length} stops finished`)
      assert.end()
    })

    stopTests.test(`${name} - finishes while it is connecting, and connect() rejects`, async (assert) => {
      const consumer = createConsumer(await createTopic(), { mode })
      const connected = consumer.connect().then(() => 'connected', err => err.message)
      await stop(consumer)
      assert.equal(await connected, 'Consumer was disconnected while it was connecting')
      assert.end()
    })

    stopTests.test(`${name} - a reconnect right after a disconnect gets its own connection`, async (assert) => {
      const topic = await createTopic()
      await send(topic, 1)
      const consumer = createConsumer(topic, { mode })
      await consumer.connect()
      const first = []
      consumer.consume(async (_err, messages) => {
        first.push(messages)
        await sleep(500)
      })
      while (!first.length) await sleep(5)

      const stopped = stop(consumer)
      await consumer.connect()
      const second = []
      consumer.consume(async (_err, messages) => { second.push(messages) })
      await stopped
      await send(topic, 1)
      while (!second.length) await sleep(5)
      await stop(consumer)
      assert.equal(first.length, 1, 'the first connection finished its message')
      assert.equal(second.length, 1, 'the second one took the next')
      assert.end()
    })
  }

  stopTests.test('a batch that is not full does not hold up the stop while messages trickle in', async (assert) => {
    const topic = await createTopic()
    const producer = new Producer(producerConfig())
    await producer.connect()
    const trickle = setInterval(() => producer.sendMessage(message(0), { topicName: topic, key: 'key' }), 200)
    const consumer = createConsumer(topic, { mode: recursive, batchSize: 100 })
    let handled = 0
    await consumer.connect()
    consumer.consume(async (_err, messages) => { handled += messages.length })
    await sleep(1500)
    const inTopic = await messagesIn(topic)
    await stop(consumer)
    assert.ok(handled <= inTopic + 1, `${handled} messages handled, ${inTopic} were there when the stop began`)
    assert.equal(await committedOffset(topic), handled, 'all of them committed')
    clearInterval(trickle)
    await stop(producer)
    assert.end()
  })

  stopTests.test('producer - everything queued is in Kafka, and everyone who waits gets an answer', async (assert) => {
    for (const sync of [true, false]) {
      const topic = await createTopic()
      const producer = new Producer(producerConfig({ sync }))
      await producer.connect()
      const sends = Array.from({ length: 50 }, (_, i) => producer.sendMessage(message(i), { topicName: topic, key: 'key' }))
      await stop(producer)
      await Promise.all(sends)
      assert.equal(await messagesIn(topic), 50, `sync ${sync}`)
    }
    assert.end()
  })

  stopTests.test('producer - finishes while it is connecting, and connect() rejects', async (assert) => {
    const producer = new Producer(producerConfig())
    const connected = producer.connect().then(() => 'connected', err => err.message)
    await stop(producer)
    assert.equal(await connected, 'Producer was disconnected while it was connecting')
    assert.end()
  })

  stopTests.test('consumer and producer together - a handler that waits for its message to be sent finishes', async (assert) => {
    const [input, output] = await Promise.all([createTopic(), createTopic()])
    await send(input, 5)
    const producer = new Producer(producerConfig({ sync: true }))
    await producer.connect()
    const consumer = createConsumer(input, { mode: recursive })
    await consumer.connect()
    const begun = []
    const finished = []
    consumer.consume(async (_err, messages) => {
      begun.push(messages)
      await producer.sendMessage(message(1), { topicName: output, key: 'key' })
      finished.push(messages)
    })
    while (!begun.length) await sleep(5)
    await Promise.all([stop(consumer), stop(producer)])
    assert.equal(finished.length, begun.length, 'every handler call finished')
    assert.equal(await messagesIn(output), finished.length, 'and its message is in Kafka')
    assert.end()
  })

  stopTests.test('registry - a producer that was still connecting is stopped with the others', async (assert) => {
    const topic = await createTopic()
    const sent = Util.Producer.produceMessage(message(1), { topicName: topic, key: 'key' }, producerConfig()).then(() => 1, () => 0)
    await Util.Producer.disconnect()
    assert.throws(() => Util.Producer.getProducer(topic), 'no producer is left')
    assert.equal(await messagesIn(topic), await sent, 'an accepted message is in Kafka')
    assert.end()
  })

  stopTests.end()
})
