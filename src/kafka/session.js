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

/**
 * One connection of a Consumer: its client, its queue and its work in progress. A consumer that
 * reconnects gets a new session, and the session before it finishes on its own.
 */
class Session {
  connected = null
  stopping = false
  stopped = null
  queue = null
  pollIntervals = []
  paused = false
  lastFetchFailed = false
  statsObserver = null
  _inFlight = 0
  _idleWaiters = []

  constructor (client) {
    this.client = client
  }

  fetch (count, onFetched) {
    this._begin()
    this.client.consume(count, (error, messages) => {
      try {
        onFetched(error, messages)
      } finally {
        this._end()
      }
    })
  }

  track (task) {
    this._begin()
    task().finally(() => this._end())
  }

  enqueue (queue, task, onDone) {
    this._begin()
    queue.push(task, (error, result) => {
      try {
        onDone(error, result)
      } finally {
        this._end()
      }
    })
  }

  pause () {
    this.client.pause(this.client.assignments())
    this.paused = true
  }

  resume () {
    this.client.resume(this.client.assignments())
    this.paused = false
  }

  /**
   * Resolves once no fetch is out and every message fetched has been handled
   */
  idle () {
    if (this._inFlight === 0) return Promise.resolve()
    return new Promise(resolve => this._idleWaiters.push(resolve))
  }

  _begin () {
    this._inFlight++
  }

  _end () {
    this._inFlight--
    if (this._inFlight > 0) return
    for (const resolve of this._idleWaiters.splice(0)) resolve()
  }
}

module.exports = Session
