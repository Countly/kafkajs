const net = require('net')
const Connection = require('../connection')
const createSocketFactory = require('../socketFactory')
const { requests } = require('../../protocol/requests')
const { newLogger } = require('testHelpers')

jest.setTimeout(60000)

const SENDS = 64
const VALUE = Buffer.alloc(512 * 1024, 1)

/** Lets one event-loop turn pass. */
const turn = () => new Promise((resolve) => setImmediate(resolve))

/**
 * An `acks: 0` Produce v7 request carrying one 512 KiB record for `partition`.
 * @param {number} partition
 */
const produceRequest = (partition) =>
  requests.Produce.protocol({ version: 7 })({
    acks: 0,
    timeout: 30000,
    compression: 0,
    producerId: 1000,
    producerEpoch: 0,
    topicData: [
      {
        topic: 'topic-a',
        partitions: [
          { partition, firstSequence: 0, messages: [{ value: VALUE, timestamp: 1700000000000 }] },
        ],
      },
    ],
  })

describe('Network > Connection > a peer that stops reading', () => {
  let server, connection
  const accepted = []

  afterEach(async () => {
    await connection?.disconnect({ drainTimeout: 0 })
    for (const socket of accepted.splice(0)) socket.destroy()
    await new Promise((resolve) => (server ? server.close(resolve) : resolve()))
    server = connection = undefined
  })

  test("holds acks 0 requests at the socket's high-water mark plus one frame, and sends them all once it reads again", async () => {
    server = net.createServer((socket) => {
      socket.pause()
      accepted.push(socket)
    })
    await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve))

    const factory = createSocketFactory()
    let socket = null
    let mostQueued = 0
    let largestFrame = 0
    const socketFactory = (options) => {
      socket = factory(options)
      const write = socket.write.bind(socket)
      socket.write = (buffer, ...rest) => {
        const taken = write(buffer, ...rest)
        largestFrame = Math.max(largestFrame, buffer.length)
        mostQueued = Math.max(mostQueued, socket.writableLength)
        return taken
      }
      return socket
    }
    connection = new Connection({
      host: '127.0.0.1',
      port: server.address().port,
      logger: newLogger(),
      socketFactory,
      clientId: 'stalled-socket',
      connectionTimeout: 5000,
      requestTimeout: 30000,
      enforceRequestTimeout: false,
      maxInFlightRequests: null,
    })
    await connection.connect()
    const drainListeners = socket.listenerCount('drain')

    const queue = { pushed: 0 }
    const push = connection.requestQueue.push.bind(connection.requestQueue)
    connection.requestQueue.push = (request) => {
      queue.pushed += 1
      return push(request)
    }
    const sends = Promise.allSettled(
      Array.from({ length: SENDS }, (_, partition) => connection.send(produceRequest(partition)))
    )
    while (queue.pushed < SENDS || accepted.length === 0) await turn()
    for (let i = 0; i < 10; i += 1) await turn()

    expect(mostQueued).toBeLessThanOrEqual(socket.writableHighWaterMark + largestFrame)

    accepted[0].resume()
    const outcomes = await sends

    expect(outcomes.map(({ status }) => status)).toEqual(Array(SENDS).fill('fulfilled'))
    expect(mostQueued).toBeLessThanOrEqual(socket.writableHighWaterMark + largestFrame)
    expect(socket.listenerCount('drain')).toEqual(drainListeners)
  })
})
