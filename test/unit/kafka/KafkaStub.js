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
 - Name Surname <name.surname@mojaloop.io>
 - Shashikant Hirugade <shashi.mojaloop@gmail.com>

 * Lazola Lucas <lazola.lucas@modusbox.com>
 * Rajiv Mothilal <rajiv.mothilal@modusbox.com>
 * Miguel de Barros <miguel.debarros@modusbox.com>

 --------------
 ******/

'use strict'

const EventEmitter = require('events')
const logger = require('../../../src/lib/logger').logger

const metadataSampleStub = {
  orig_broker_id: 1,
  orig_broker_name: 'stub-broker',
  brokers: [
    {
      id: 0,
      host: 'localhost',
      port: 9092
    }
  ],
  topics: [
    {
      name: 'test',
      partitions: [
        {
          id: 0,
          leader: 0,
          replicas: [1],
          isrs: [1]
        }
      ]
    }
  ]
}

const watermarkOffsetSampleStub = {
  high: 10,
  low: 0
}

const messageSampleStub = {
  value: null,
  topic: 'test',
  partition: 0,
  offset: 1,
  key: 'key',
  size: 0,
  timestamp: Date.now()
}

// KafkaClient Stub
class KafkaClient extends EventEmitter {
  // this function is called in every method so we can dummy it
  _dummyFunction () {
  }

  constructor () {
    super()
    super.setMaxListeners(0) // Temporarily disable the max listener limit
    this._dummyFunction()
  }

  connect (err, info) {
    if (err) {
      logger.error(err)
    }
    this.emit('ready', true)
    this.metrics = {}
    this.metrics.connectionOpened = Date.now()
    this.name = 'KafkaStub'
    if (info) {
      info(null, this.metrics)
    }
    this._dummyFunction()
  }

  disconnect (cb = (err) => {
    if (err) {
      logger.error(err)
    }
  }) {
    cb(null, this.metrics)
    this.emit('disconnected', this.metrics)
    this._dummyFunction()
  }

  getMetadata (_metadataOptions, cb = (err) => {
    if (err) {
      logger.error(err)
    }
  }) {
    const metadataSample = { ...metadataSampleStub }

    if (cb) {
      cb(null, metadataSample)
    }
    this._dummyFunction()
  }

  isConnected () {
    this._dummyFunction()
    return true
  }

  connectedTime () {
    this._dummyFunction()
    return 0
  }

  queryWatermarkOffsets (topic, partition, timeout, cb) {
    if (topic === 'error') {
      cb(new Error('error'))
    } else {
      cb(null, {
        highOffset: 10,
        lowOffset: 0
      })
    }
  }
}

// KafkaConsumer Stub
class KafkaConsumer extends KafkaClient {
  // this function is called in every method so we can dummy it
  _dummyFunction () {
    // this.emit('event.log', 'event.log')
    // this.emit('event.error', 'event.error')
    // this.emit('error', 'error')
  }

  testKafkaConsumersEmitters (event, message) {
    this.emit(event, message)
  }

  setDefaultConsumeTimeout () {
    this._dummyFunction()
  }

  assignments () {
    this._dummyFunction()
    return [{ topic: 'test', partition: 0 }]
  }

  subscribe (topics) {
    this._dummyFunction()
    return topics
  }

  // Answers each fetch later and exactly once, like the real client. After the given number
  // of rounds a fetch stays out, as on a topic without messages
  constructor ({ rounds = Infinity } = {}) {
    super()
    this._roundsLeft = rounds
  }

  consume (number, cb) {
    if (this._roundsLeft <= 0) return
    const value = Buffer.from(JSON.stringify({ hello: 'world' }), 'utf8')
    const messages = Array.from({ length: Math.min(number, 9) }, (_, index) => ({
      value,
      topic: 'test',
      partition: 0,
      offset: index,
      key: index,
      size: value.length,
      timestamp: Date.now()
    }))
    setImmediate(() => {
      this._roundsLeft--
      cb(null, messages)
    })
  }

  commit (topicPartition) {
    this._dummyFunction()
    return topicPartition
  }

  commitMessage (msg) {
    this._dummyFunction()
    return msg
  }

  commitSync (topicPartition) {
    this._dummyFunction()
    return topicPartition
  }

  commitMessageSync (msg) {
    this._dummyFunction()
    return msg
  }

  getWatermarkOffsets () {
    const watermarkOffsetSample = { ...watermarkOffsetSampleStub }
    this._dummyFunction()
    return watermarkOffsetSample
  }

  resume () {
    this._dummyFunction()
  }

  pause () {
    this._dummyFunction()
  }
}

class KafkaConsumerForLagTests extends KafkaConsumer {
  assign () {
    this._dummyFunction()
  }

  committed (topicPartition, timeout, cb) {
    cb(null, [{ topic: 'test', partition: 0, offset: 5 }])
  }

  connect (metadata, cb) {
    cb(null, {
      topics: [{
        name: 'test',
        partitions: [{
          id: 0
        }]
      }, {
        name: 'error',
        partitions: [{
          id: 0
        }]
      }]
    })
  }
}

// KafkaConsumer Stub
class KafkaConsumerForEventTests extends KafkaConsumer {
  connect (err, info) {
    super.connect(err, info)

    this.emit('warning', 'warning')
    this.emit('event.error', 'event.error')
    this.emit('error', 'error')
    this.emit('event.log', 'event.log')
    this.emit('event.throttle', 'event.throttle')
    this.emit('event.stats', 'event.stats')
    this.emit('data', 'data') // currently commented out due to performance reasons!
    this.emit('partition.eof', 'partition.eof')

    info(null, this.metrics)
    this._dummyFunction()
  }
}

// KafkaConsumer Stub
class KafkaProducer extends KafkaClient {
  setPollInterval () {
  }

  flush (timeout, cb) {
    if (cb) setImmediate(cb)
  }

  produce () {
  }
}

class KafkaSyncProducer extends KafkaClient {
  setPollInterval () {
  }

  flush (timeout, cb) {
    if (cb) setImmediate(cb)
  }

  produce (arg1, arg2, arg3, arg4, arg5, arg6, arg7) {
    const err = null
    const offset = 1
    arg7(err, offset) // callback for deliver-report
  }
}

// KafkaProducerForEventTests Stub
class KafkaProducerForEventTests extends KafkaProducer {
  connect (err, info) {
    super.connect(err, info)

    this.emit('event.error', 'event.error')
    this.emit('error', 'error')
    this.emit('event.log', 'event.log')
    this.emit('event.throttle', 'event.throttle')
    this.emit('event.stats', 'event.stats')
    this.emit('delivery-report', 'delivery-report')

    info(null, this.metrics)
    this._dummyFunction()
  }
}

exports.metadataSampleStub = metadataSampleStub
exports.watermarkOffsetSampleStub = watermarkOffsetSampleStub
exports.messageSampleStub = messageSampleStub
exports.KafkaClient = KafkaClient
exports.KafkaConsumer = KafkaConsumer
exports.KafkaProducer = KafkaProducer
exports.KafkaSyncProducer = KafkaSyncProducer
exports.KafkaConsumerForLagTests = KafkaConsumerForLagTests
exports.KafkaConsumerForEventTests = KafkaConsumerForEventTests
exports.KafkaProducerForEventTests = KafkaProducerForEventTests
