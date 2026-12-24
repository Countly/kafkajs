/* eslint-disable no-new-wrappers -- boxed primitives are inputs under test */
const { Kafka, CompressionTypes, CompressionCodecs } = require('../../../index')
const { exposedGc } = require('../../../testHelpers/exposedGc')
const {
  KafkaJSApplicationRecoverableError,
  KafkaJSBrokerNotFound,
  KafkaJSDeliveryTimeout,
  KafkaJSInvalidConfigurationError,
  KafkaJSNonRetriableError,
  KafkaJSNotImplemented,
  KafkaJSNumberOfRetriesExceeded,
  KafkaJSProducerClosedError,
  KafkaJSRecordTooLargeError,
  KafkaJSTransactionAbortableError,
} = require('../../errors')
const handlerContext = require('../../consumer/handlerContext')
const Cluster = require('../../cluster')
const OffsetOperations = require('../../consumer/offsetManager/offsetOperations')
const TransactionOffsets = require('../state/transactionOffsets')
const apiKeys = require('../../protocol/requests/apiKeys')
const { createErrorFromCode } = require('../../protocol/error')
const Decoder = require('../../protocol/decoder')
const RecordBatchDecoder = require('../../protocol/recordBatch/v0/decoder')
const Broker = require('../../broker')
const gzip = require('../../protocol/message/compression/gzip')
const snappy = require('../../protocol/message/compression/snappy')
const lz4 = require('../../protocol/message/compression/lz4')
const zstd = require('../../protocol/message/compression/zstd')
const { Admission } = require('../state/admission')
const Accumulator = require('../state/accumulator')
const { BATCH_DEBIT, RECORD_OVERHEAD, RequestBudget, SEND_CHARGE } = require('../state/recordSize')
const DeliveryCallbacks = require('../deliveryCallbacks')
const PartitionOrder = require('../partitionOrder')
const { readRequestHeader } = require('../../../testHelpers/fakeSocket')
const { createScriptedCluster, producerScript } = require('../../../testHelpers/scriptedCluster')
const { TOPIC, TOPIC_ID } = require('../../consumer/__tests__/fixtures/fetchHarness')

const VALUE = 'send-option-row'
const MESSAGES = [{ value: VALUE, timestamp: 1000 }]
const ORIGINAL_CODECS = { ...CompressionCodecs }
/** A registry key that is a symbol, registered as an alias by the rows that need one. */
const ALIAS = Symbol('gzip alias')
/** The real admission, taken before any spy replaces it, for spies that log and call through. */
const ADMIT = Admission.prototype.acquire
const CODECS = { 1: gzip, 2: snappy, 3: lz4, 4: zstd }
/** Short, fixed backoffs: a retried batch waits 10 ms. */
const RETRY = { retries: 10, initialRetryTime: 10, maxRetryTime: 10, factor: 0 }
const PATHS = [
  ['the idempotent path', {}],
  ['the plain path', { idempotent: false }],
]

/** The two sends, each with the request one record and the given `acks` make. */
const SENDS = [
  ['send', (acks) => ({ topic: TOPIC, messages: MESSAGES, acks })],
  ['sendBatch', (acks) => ({ topicMessages: [{ topic: TOPIC, messages: MESSAGES }], acks })],
]

const tick = () => new Promise((resolve) => setImmediate(resolve))

/**
 * Watches a promise for a bounded number of event-loop turns.
 * @param {Promise<*>} promise
 * @param {number} [turns=2000]
 * @returns {Promise<{ status: string, value?: *, error?: Error }>} its state after the turns
 */
const outcome = async (promise, turns = 2000) => {
  const state = { status: 'pending' }
  promise.then(
    (value) => Object.assign(state, { status: 'fulfilled', value }),
    (error) => Object.assign(state, { status: 'rejected', error })
  )
  for (let i = 0; i < turns && state.status === 'pending'; i += 1) await tick()
  return state
}

/**
 * Waits for a promise to settle, however long a real codec takes: compression runs on the zlib or
 * native thread pool, so a count of event-loop turns says nothing about its progress. A promise that
 * never settles ends at the test's own timeout.
 * @param {Promise<*>} promise
 * @returns {Promise<{ status: string, value?: *, error?: Error }>} its final state
 */
const settled = (promise) =>
  promise.then(
    (value) => ({ status: 'fulfilled', value }),
    (error) => ({ status: 'rejected', error })
  )

/**
 * The Produce requests the client wrote, read from their bytes: acks, timeout and, per partition,
 * its whole record batch, the codec bits of that batch, its producer id, epoch and base sequence,
 * its record count and the batch body after its header.
 * @param {import('../../../testHelpers/scriptedCluster').ScriptedCluster} cluster
 * @returns {Array<{ acks: number, timeout: number, partitions: Array<{ partition: number,
 *   batch: Buffer, codec: number, producerId: bigint, epoch: number, sequence: number,
 *   count: number, body: Buffer }> }>}
 */
const producedBy = (cluster) =>
  cluster
    .sockets()
    .flatMap((socket) => socket.writes)
    .filter((frame) => frame.readInt16BE(4) === apiKeys.Produce)
    .map((frame) => {
      const decoder = new Decoder(frame.subarray(readRequestHeader(frame).byteLength))
      decoder.readUVarIntString()
      const acks = decoder.readInt16()
      const timeout = decoder.readInt32()
      const partitions = decoder.readUVarIntArray((topic) => {
        if (frame.readInt16BE(6) >= 13) topic.readUuid()
        else topic.readUVarIntString()
        const entries = topic.readUVarIntArray((entry) => {
          const partition = entry.readInt32()
          const records = entry.readUVarIntBytes()
          entry.readTaggedFields()
          return {
            partition,
            batch: records,
            codec: records.readInt16BE(21) & 7,
            producerId: records.readBigInt64BE(43),
            epoch: records.readInt16BE(51),
            sequence: records.readInt32BE(53),
            count: records.readInt32BE(57),
            body: records.subarray(61, 12 + records.readInt32BE(8)),
          }
        })
        topic.readTaggedFields()
        return entries
      })
      return { acks, timeout, partitions: partitions.flat() }
    })

/** A real producer over a scripted cluster whose topic has two partitions led by one node. */
class Rig {
  /**
   * @param {object} [options] producer options over `linger: 0`
   * @param {{ silent?: boolean, partitions?: number, profile?: string }} [setup] `silent`: the
   *   broker never answers a Produce request, as a broker does not answer one with acks 0;
   *   `profile`: what the cluster advertises, `tv2` for a transactional producer
   * @returns {Promise<Rig>} connected
   */
  static async start(options = {}, { silent = false, partitions = 2, profile } = {}) {
    const cluster = producerScript(
      createScriptedCluster({ nodes: [{ id: 0, host: 'node0', port: 9092 }], profile }),
      { topic: TOPIC, partitions }
    )
    if (silent) cluster.answer('Produce', () => new Promise(() => {}))
    const producer = new Kafka(cluster.kafkaOptions()).producer({ linger: 0, ...options })
    await producer.connect()
    return new Rig(cluster, producer)
  }

  constructor(cluster, producer) {
    this.cluster = cluster
    this.producer = producer
  }

  /** @returns {ReturnType<typeof producedBy>} */
  produced() {
    return producedBy(this.cluster)
  }

  /** @returns {Promise<void>} once the producer is closed and the cluster is checked */
  async close() {
    await this.producer.disconnect({ timeout: 0 })
    this.cluster.assertClean()
  }
}

/**
 * @param {Buffer} body a batch body
 * @param {number} codec its codec bits
 * @returns {Promise<boolean>} whether the body, decompressed by the codec its bits name, holds the
 *   row's value
 */
const carriesValue = async (body, codec) => {
  const records = codec === 0 ? body : await CODECS[codec].decompress(body)
  return records.includes(Buffer.from(VALUE))
}

/** @param {number} codec @returns {boolean} whether this platform can run the built-in codec */
const runs = (codec) => (codec === 3 ? lz4.isSupported : codec === 4 ? zstd.isSupported : true)

const acks = (value) => () => ({ acks: value })
const timeout = (value) => () => ({ timeout: value })
const compression = (value) => () => ({ compression: value })

/**
 * @param {Function} method a conversion method
 * @returns {Function} `method` with an own `call` that is not the language's, so only an
 *   invocation that never reads `call` can run it
 */
const shadowed = (method) => Object.defineProperty(method, 'call', { value: undefined })

const ACKS_WRITTEN = [
  ['absent', -1, () => ({})],
  ['undefined', -1, acks(undefined)],
  ['-1', -1, acks(-1)],
  ['1', 1, acks(1)],
  ['0', 0, acks(0)],
  ['-0', 0, acks(-0)],
  ['1.0', 1, acks(1.0)],
  ['1.5', 1, acks(1.5)],
  ['1.9', 1, acks(1.9)],
  ['-1.5', -1, acks(-1.5)],
  ['-1.9', -1, acks(-1.9)],
  ["'0'", 0, acks('0')],
  ["'-0'", 0, acks('-0')],
  ["'+0'", 0, acks('+0')],
  ["' 0 '", 0, acks(' 0 ')],
  ["'00'", 0, acks('00')],
  ["'0.0'", 0, acks('0.0')],
  ["'0x0'", 0, acks('0x0')],
  ["'0b0'", 0, acks('0b0')],
  ["'0o0'", 0, acks('0o0')],
  ["'0e5'", 0, acks('0e5')],
  ["'\\t0\\n'", 0, acks('\t0\n')],
  ["'1'", 1, acks('1')],
  ["'+1'", 1, acks('+1')],
  ["' 1 '", 1, acks(' 1 ')],
  ["'1.0'", 1, acks('1.0')],
  ["'0x1'", 1, acks('0x1')],
  ["'1.5'", 1, acks('1.5')],
  ["'-1'", -1, acks('-1')],
  ["' -1 '", -1, acks(' -1 ')],
  ["'-1.5'", -1, acks('-1.5')],
  ['true', 1, acks(true)],
  ['new Number(1)', 1, () => ({ acks: new Number(1) })],
  ['new Number(-1)', -1, () => ({ acks: new Number(-1) })],
  ['new Number(0)', 0, () => ({ acks: new Number(0) })],
  ['new Number(-0)', 0, () => ({ acks: new Number(-0) })],
  ["new String('1')", 1, () => ({ acks: new String('1') })],
  ["new String('0')", 0, () => ({ acks: new String('0') })],
  ['new Boolean(true)', 1, () => ({ acks: new Boolean(true) })],
  ['[1]', 1, acks([1])],
  ["['1']", 1, acks(['1'])],
  ['[0]', 0, acks([0])],
  ["['0']", 0, acks(['0'])],
  ['{ valueOf: () => 1 }', 1, () => ({ acks: { valueOf: () => 1 } })],
  ["{ [Symbol.toPrimitive]: () => '1' }", 1, () => ({ acks: { [Symbol.toPrimitive]: () => '1' } })],
  ['{ valueOf: () => 0 }', 0, () => ({ acks: { valueOf: () => 0 } })],
  [
    "{ valueOf: () => ({}), toString: () => '1' }",
    1,
    () => ({ acks: { valueOf: () => ({}), toString: () => '1' } }),
  ],
  ["{ toString: () => '-1' }", -1, () => ({ acks: { toString: () => '-1' } })],
  ['a valueOf whose own call is undefined', 1, () => ({ acks: { valueOf: shadowed(() => 1) } })],
  [
    'a toString whose own call is undefined',
    -1,
    () => ({ acks: { toString: shadowed(() => '-1') } }),
  ],
  [
    'a Symbol.toPrimitive whose own call is undefined',
    1,
    () => ({ acks: { [Symbol.toPrimitive]: shadowed(() => '1') } }),
  ],
  ['new Date(1)', 1, () => ({ acks: new Date(1) })],
  ['new Date(-1)', -1, () => ({ acks: new Date(-1) })],
  ['new Date(0)', 0, () => ({ acks: new Date(0) })],
]

const ACKS_REFUSED = [
  ['0.5', acks(0.5)],
  ['-0.5', acks(-0.5)],
  ['1e-9', acks(1e-9)],
  ['2', acks(2)],
  ['-2', acks(-2)],
  ['3', acks(3)],
  ['32767', acks(32767)],
  ['1e3', acks(1e3)],
  ['32768', acks(32768)],
  ['1e10', acks(1e10)],
  ['Infinity', acks(Infinity)],
  ['-Infinity', acks(-Infinity)],
  ['NaN', acks(NaN)],
  ["'0.5'", acks('0.5')],
  ["'-0.5'", acks('-0.5')],
  ["'1e-9999'", acks('1e-9999')],
  ["'-1e-9999'", acks('-1e-9999')],
  ["'1e-400'", acks('1e-400')],
  ["'0_0'", acks('0_0')],
  ["'-0x0'", acks('-0x0')],
  ["''", acks('')],
  ["' '", acks(' ')],
  ["'\\n'", acks('\n')],
  ["'abc'", acks('abc')],
  ["'1a'", acks('1a')],
  ["'1,2'", acks('1,2')],
  ["'Infinity'", acks('Infinity')],
  ["'1e999'", acks('1e999')],
  ["'2'", acks('2')],
  ["'-2'", acks('-2')],
  ['false', acks(false)],
  ['null', acks(null)],
  ['0n', acks(0n)],
  ['1n', acks(1n)],
  ['-1n', acks(-1n)],
  ["Symbol('acks')", acks(Symbol('acks'))],
  ['new Number(0.5)', () => ({ acks: new Number(0.5) })],
  ['new Number(NaN)', () => ({ acks: new Number(NaN) })],
  ["new String('')", () => ({ acks: new String('') })],
  ["new String('1e-9999')", () => ({ acks: new String('1e-9999') })],
  ["['1e-9999']", acks(['1e-9999'])],
  ["{ valueOf: () => '1e-9999' }", () => ({ acks: { valueOf: () => '1e-9999' } })],
  ['new Boolean(false)', () => ({ acks: new Boolean(false) })],
  ['[]', acks([])],
  ['[1, 2]', acks([1, 2])],
  ['{}', acks({})],
  ['{ valueOf: () => false }', () => ({ acks: { valueOf: () => false } })],
  ['{ valueOf: () => null }', () => ({ acks: { valueOf: () => null } })],
  ['{ valueOf: () => undefined }', () => ({ acks: { valueOf: () => undefined } })],
  ['new Date()', () => ({ acks: new Date() })],
  ['new Date(2)', () => ({ acks: new Date(2) })],
  ['new Date(NaN)', () => ({ acks: new Date(NaN) })],
  ['a function', acks(() => 1)],
]

const ZERO_ACCEPTED = ['0', ' 0 ', '+0', '-0', '0.0', '.0', '0.', '0e5', '0x0', '0b0', '0o0', '00']
const ZERO_ACCEPTED_ALSO = ['0.0e5', '-0E-7', '+.0', '0X00', '0O0', '0B00']
const ZERO_REFUSED = ['', ' ', '1e-400', '0.0000001', 'zero', '0n', '０', '0e', '-0b0']

const TIMEOUT_WRITTEN = [
  ['absent', 30000, () => ({})],
  ['2147483647', 2147483647, timeout(2147483647)],
  ['-2147483648', -2147483648, timeout(-2147483648)],
  ['1000', 1000, timeout(1000)],
  ['0', 0, timeout(0)],
  ['1.5', 1, timeout(1.5)],
  ['-1.5', -1, timeout(-1.5)],
  ["'1000'", 1000, timeout('1000')],
  ["' 1000 '", 1000, timeout(' 1000 ')],
  ["'0x10'", 16, timeout('0x10')],
  ['[1000]', 1000, timeout([1000])],
  ['new Number(1000)', 1000, () => ({ timeout: new Number(1000) })],
  ['new Date(1000)', 1000, () => ({ timeout: new Date(1000) })],
  ['null', 0, timeout(null)],
  ['false', 0, timeout(false)],
  ["''", 0, timeout('')],
  ['[]', 0, timeout([])],
  ['true', 1, timeout(true)],
  ['NaN', 0, timeout(NaN)],
  ["'abc'", 0, timeout('abc')],
  ['{}', 0, timeout({})],
  ['{ valueOf: () => undefined }', 0, () => ({ timeout: { valueOf: () => undefined } })],
]

const TIMEOUT_REFUSED = [
  ['2147483647.5', timeout(2147483647.5)],
  ['-2147483648.5', timeout(-2147483648.5)],
  ['2147483648', timeout(2147483648)],
  ['Infinity', timeout(Infinity)],
  ['-Infinity', timeout(-Infinity)],
  ["'1e10'", timeout('1e10')],
  ['0n', timeout(0n)],
  ["Symbol('timeout')", timeout(Symbol('timeout'))],
]

const COMPRESSION_WRITTEN = [
  ['absent', 0, () => ({})],
  ['0', 0, compression(0)],
  ['-0', 0, compression(-0)],
  ['1', 1, compression(1)],
  ['2', 2, compression(2)],
  ['3', 3, compression(3)],
  ['4', 4, compression(4)],
  ["'1'", 1, compression('1')],
  ["'2'", 2, compression('2')],
  ["'3'", 3, compression('3')],
  ["'4'", 4, compression('4')],
  ['new Number(2)', 2, () => ({ compression: new Number(2) })],
  ["new String('3')", 3, () => ({ compression: new String('3') })],
  ['[4]', 4, compression([4])],
  ["['1']", 1, compression(['1'])],
  [
    "{ valueOf: () => 9, toString: () => '1' }",
    1,
    () => ({ compression: { valueOf: () => 9, toString: () => '1' } }),
  ],
  ["'0'", 0, compression('0')],
  ["{ toString: () => '0' }", 0, () => ({ compression: { toString: () => '0' } })],
]

const COMPRESSION_REFUSED = [
  [
    "{ valueOf: () => 2, toString: () => '1' }",
    () => ({ compression: { valueOf: () => 2, toString: () => '1' } }),
  ],
  [
    "{ [Symbol.toPrimitive]: (hint) => (hint === 'number' ? 1 : '0') }",
    () => ({ compression: { [Symbol.toPrimitive]: (hint) => (hint === 'number' ? 1 : '0') } }),
  ],
  ['9', compression(9)],
  ['-7', compression(-7)],
  ['1.5', compression(1.5)],
  ['5', compression(5)],
  ['6', compression(6)],
  ['7', compression(7)],
  ['8', compression(8)],
  ['NaN', compression(NaN)],
  ['Infinity', compression(Infinity)],
  ["' 1'", compression(' 1')],
  ["'01'", compression('01')],
  ["'1.0'", compression('1.0')],
  ["''", compression('')],
  ['null', compression(null)],
  ['true', compression(true)],
  ['false', compression(false)],
  ['0n', compression(0n)],
  ['1n', compression(1n)],
  ["Symbol('compression')", compression(Symbol('compression'))],
  [
    '{ [Symbol.toPrimitive]: () => undefined }',
    () => ({ compression: { [Symbol.toPrimitive]: () => undefined } }),
  ],
  [
    'a number that converts to a registry key only as an object',
    () => ({
      compression: { [Symbol.toPrimitive]: (hint) => (hint === 'number' ? 1 : {}) },
    }),
  ],
]

const distinct = () => require('../../protocol/message/compression/gzip')

const REGISTRY_WRITTEN = [
  [
    '9 with CompressionCodecs[9] = CompressionCodecs[1]',
    1,
    () => {
      CompressionCodecs[9] = CompressionCodecs[1]
    },
    compression(9),
  ],
  [
    "'9' with CompressionCodecs[9] = CompressionCodecs[1]",
    1,
    () => {
      CompressionCodecs[9] = CompressionCodecs[1]
    },
    compression('9'),
  ],
  [
    '[9] with CompressionCodecs[9] = CompressionCodecs[1]',
    1,
    () => {
      CompressionCodecs[9] = CompressionCodecs[1]
    },
    compression([9]),
  ],
  [
    'new Number(9) with CompressionCodecs[9] = CompressionCodecs[1]',
    1,
    () => {
      CompressionCodecs[9] = CompressionCodecs[1]
    },
    () => ({ compression: new Number(9) }),
  ],
  [
    'an object that is 1 as a number and a symbol registered as CompressionCodecs[1] as a string',
    1,
    () => {
      CompressionCodecs[ALIAS] = CompressionCodecs[1]
    },
    () => ({ compression: { [Symbol.toPrimitive]: (hint) => (hint === 'number' ? 1 : ALIAS) } }),
  ],
  [
    "0 with a function registered under '0'",
    0,
    () => {
      CompressionCodecs[0] = CompressionCodecs[1]
    },
    compression(0),
  ],
]

const REGISTRY_REFUSED = [
  [
    '9 with CompressionCodecs[9] = CompressionCodecs[2]',
    () => {
      CompressionCodecs[9] = CompressionCodecs[2]
    },
    compression(9),
  ],
  [
    '9 with a distinct function registered as CompressionCodecs[9]',
    () => {
      CompressionCodecs[9] = distinct
    },
    compression(9),
  ],
  [
    '8 with CompressionCodecs[8] = CompressionCodecs[1]',
    () => {
      CompressionCodecs[8] = CompressionCodecs[1]
    },
    compression(8),
  ],
  [
    "'8' with CompressionCodecs[8] = CompressionCodecs[1]",
    () => {
      CompressionCodecs[8] = CompressionCodecs[1]
    },
    compression('8'),
  ],
  [
    '13 with CompressionCodecs[13] registered',
    () => {
      CompressionCodecs[13] = CompressionCodecs[1]
    },
    compression(13),
  ],
  [
    "'0' with a function registered under '0'",
    () => {
      CompressionCodecs[0] = CompressionCodecs[1]
    },
    compression('0'),
  ],
]

describe('Producer > send options', () => {
  let rig, acquire, debit

  beforeEach(() => {
    acquire = jest.spyOn(Admission.prototype, 'acquire')
    debit = jest.spyOn(Admission.prototype, 'debit')
  })

  afterEach(async () => {
    try {
      if (rig) await rig.close()
    } finally {
      rig = null
      jest.useRealTimers()
      jest.restoreAllMocks()
      for (const key of Reflect.ownKeys(CompressionCodecs)) {
        if (!(key in ORIGINAL_CODECS)) delete CompressionCodecs[key]
      }
      for (const [key, factory] of Object.entries(ORIGINAL_CODECS)) {
        Object.defineProperty(CompressionCodecs, key, {
          value: factory,
          writable: true,
          enumerable: true,
          configurable: true,
        })
      }
    }
  })

  /**
   * Sends one record with `options` from `make()` on a producer started with `producerOptions`,
   * and expects the send to complete with one request that carries what the row says.
   * @returns {Promise<object>} the one Produce request
   */
  const expectWritten = async (make, producerOptions, silent) => {
    rig = await Rig.start(producerOptions, { silent })
    await rig.producer.send({ topic: TOPIC, messages: MESSAGES, ...make() })
    const produced = rig.produced()
    expect(produced).toHaveLength(1)
    return produced[0]
  }

  /**
   * Sends one record with `options` from `make()` on an idempotent producer and expects the send
   * to be refused at the call: nothing admitted, charged or written, idempotence still on.
   * @returns {Promise<Error>} the refusal
   */
  const expectRefused = async (make, type = KafkaJSInvalidConfigurationError) => {
    rig = await Rig.start()
    const error = await rig.producer.send({ topic: TOPIC, messages: MESSAGES, ...make() }).then(
      () => null,
      (failure) => failure
    )
    expect(error).toBeInstanceOf(type)
    await tick()
    expect(acquire).not.toHaveBeenCalled()
    expect(debit).not.toHaveBeenCalled()
    expect(rig.produced()).toEqual([])
    expect(rig.producer.isIdempotent()).toBe(true)
    return error
  }

  describe('acks', () => {
    test.each(ACKS_WRITTEN)('%s is written as %s', async (_, wire, make) => {
      const request = await expectWritten(make, { idempotent: false }, wire === 0)
      expect(request.acks).toBe(wire)
      const [record] = rig.cluster.requests().filter(({ api }) => api === 'Produce')
      expect(record.answeredOrder === undefined).toBe(wire === 0)
    })

    test.each(ACKS_REFUSED)(
      '%s is refused at the call: nothing admitted, written or switched',
      async (_, make) => {
        await expectRefused(make)
      }
    )

    test.each(ZERO_ACCEPTED)('the zero grammar accepts %p', async (text) => {
      const request = await expectWritten(acks(text), { idempotent: false }, true)
      expect(request.acks).toBe(0)
    })

    test.each(ZERO_ACCEPTED_ALSO)('the zero grammar also accepts %p', async (text) => {
      const request = await expectWritten(acks(text), { idempotent: false }, true)
      expect(request.acks).toBe(0)
    })

    test.each(ZERO_REFUSED)('the zero grammar refuses %p', async (text) => {
      await expectRefused(acks(text))
    })

    test.each([
      ["'-1'", acks('-1')],
      ["' -1 '", acks(' -1 ')],
      ['new Number(-1)', () => ({ acks: new Number(-1) })],
      ['[-1]', acks([-1])],
    ])('an explicitly idempotent producer sends %s as -1 and stays idempotent', async (_, make) => {
      const request = await expectWritten(make, { idempotent: true })
      expect(request.acks).toBe(-1)
      expect(rig.producer.isIdempotent()).toBe(true)
    })

    test('an object whose conversion throws rejects the send with that error', async () => {
      const thrown = new Error('acks conversion failed')
      const error = await expectRefused(
        () => ({
          acks: {
            valueOf() {
              throw thrown
            },
          },
        }),
        Error
      )
      expect(error).toBe(thrown)
    })

    test('an object that converts to no primitive is refused with no cause', async () => {
      const error = await expectRefused(() => ({
        acks: { valueOf: () => ({}), toString: () => ({}) },
      }))
      expect(error.cause).toBeUndefined()
    })
  })

  describe('timeout', () => {
    test.each(TIMEOUT_WRITTEN)('%s is written as %s', async (_, wire, make) => {
      const request = await expectWritten(make)
      expect(request.timeout).toBe(wire)
    })

    test.each(TIMEOUT_REFUSED)(
      '%s is refused at the call: nothing admitted, written or switched',
      async (_, make) => {
        await expectRefused(make)
      }
    )

    test('an object whose conversion throws rejects the send with that error', async () => {
      const thrown = new Error('timeout conversion failed')
      const error = await expectRefused(
        () => ({
          timeout: {
            valueOf() {
              throw thrown
            },
          },
        }),
        Error
      )
      expect(error).toBe(thrown)
    })
  })

  describe('compression', () => {
    test.each(COMPRESSION_WRITTEN)(
      '%s is written with codec bits %s and compressed by that codec',
      async (_, bits, make) => {
        if (!runs(bits)) {
          await expectRefused(make, KafkaJSNotImplemented)
          return
        }
        const { partitions } = await expectWritten(make)
        expect(partitions.map(({ codec }) => codec)).toEqual([bits])
        expect(await carriesValue(partitions[0].body, bits)).toBe(true)
      }
    )

    test.each(COMPRESSION_REFUSED)(
      '%s is refused at the call: nothing admitted, written or switched',
      async (_, make) => {
        await expectRefused(make)
      }
    )

    test.each([
      ['number', 'valueOf'],
      ['string', 'toString'],
    ])(
      'an object whose %s conversion throws rejects the send with that error',
      async (_, method) => {
        const thrown = new Error('compression conversion failed')
        // The number hint runs first and must give bits 1 for the string hint to be reached.
        const compression =
          method === 'valueOf'
            ? {
                valueOf() {
                  throw thrown
                },
              }
            : {
                valueOf: () => 1,
                toString() {
                  throw thrown
                },
              }
        const error = await expectRefused(() => ({ compression }), Error)
        expect(error).toBe(thrown)
      }
    )

    test('a symbol key with no codec is refused naming the symbol, not as an unconvertible value', async () => {
      const error = await expectRefused(() => ({
        compression: { [Symbol.toPrimitive]: (hint) => (hint === 'number' ? 1 : ALIAS) },
      }))
      expect(error.message).toContain('CompressionCodecs[Symbol(gzip alias)]')
      expect(error.cause).toBeUndefined()
    })

    test('a built-in codec this platform cannot run is refused at the call with KafkaJSNotImplemented', async () => {
      jest.replaceProperty(zstd, 'isSupported', false)
      const error = await expectRefused(compression(CompressionTypes.ZSTD), KafkaJSNotImplemented)
      expect(error.message).toBe(zstd.NOT_SUPPORTED_MESSAGE)
    })
  })

  describe('the codec registry', () => {
    test.each(REGISTRY_WRITTEN)(
      '%s is written with codec bits %s and compressed by that codec',
      async (_, bits, register, make) => {
        rig = await Rig.start()
        register()
        const state = await settled(
          rig.producer.send({ topic: TOPIC, messages: MESSAGES, ...make() })
        )
        expect(state.status).toBe('fulfilled')
        const [{ partitions }] = rig.produced()
        expect(partitions.map(({ codec }) => codec)).toEqual([bits])
        expect(await carriesValue(partitions[0].body, bits)).toBe(true)
      }
    )

    test.each(REGISTRY_REFUSED)(
      '%s is refused at the call: nothing admitted, written or switched',
      async (_, register, make) => {
        register()
        await expectRefused(make)
      }
    )

    test('the registry is read once at the key and once at the canonical key, before admission', async () => {
      const log = []
      rig = await Rig.start()
      acquire.mockImplementation(function (...args) {
        log.push('admission')
        return ADMIT.apply(this, args)
      })
      const factory = ORIGINAL_CODECS[CompressionTypes.GZIP]
      for (const key of ['9', '1']) {
        Object.defineProperty(CompressionCodecs, key, {
          configurable: true,
          enumerable: true,
          get: () => {
            log.push(`registry ${key}`)
            return factory
          },
        })
      }

      const state = await settled(
        rig.producer.send({ topic: TOPIC, messages: MESSAGES, compression: 9 })
      )

      expect(state.status).toBe('fulfilled')
      expect(log).toEqual(['registry 9', 'registry 1', 'admission'])
      const [{ partitions }] = rig.produced()
      expect(partitions.map(({ codec }) => codec)).toEqual([CompressionTypes.GZIP])
      expect(await carriesValue(partitions[0].body, CompressionTypes.GZIP)).toBe(true)
    })
  })

  describe('reads and conversions', () => {
    /**
     * A request whose option reads and conversions are logged; `acks` converts to -1, `timeout`
     * to 1000 and `compression` to `bits` and `String(bits)`. Its other fields are plain.
     * @param {string[]} log
     * @param {number} bits
     * @param {object} fields plain fields, such as `topic` and `messages`
     * @returns {object}
     */
    const recorded = (log, bits, fields) =>
      Object.defineProperties(
        { ...fields },
        {
          acks: {
            enumerable: true,
            get() {
              log.push('read acks')
              return {
                [Symbol.toPrimitive]: (hint) => {
                  log.push(`acks toPrimitive ${hint}`)
                  return -1
                },
              }
            },
          },
          timeout: {
            enumerable: true,
            get() {
              log.push('read timeout')
              return {
                valueOf: () => {
                  log.push('timeout valueOf')
                  return 1000
                },
              }
            },
          },
          compression: {
            enumerable: true,
            get() {
              log.push('read compression')
              return {
                valueOf: () => {
                  log.push('compression valueOf')
                  return bits
                },
                toString: () => {
                  log.push('compression toString')
                  return String(bits)
                },
              }
            },
          },
        }
      )

    const READS = [
      'read acks',
      'read timeout',
      'read compression',
      'acks toPrimitive number',
      'timeout valueOf',
      'compression valueOf',
      'compression toString',
      'admission',
    ]

    /** Logs each admission into `log`, calling through. */
    const logAdmission = (log) => {
      acquire.mockImplementation(function (...args) {
        log.push('admission')
        return ADMIT.apply(this, args)
      })
    }

    test('startedAt is taken before the first option is read: a getter that spends the delivery deadline makes the send time out unsent', async () => {
      rig = await Rig.start({ deliveryTimeout: 5000 })
      const now = performance.now.bind(performance)
      let shift = 0
      jest.spyOn(performance, 'now').mockImplementation(() => now() + shift)

      const error = await rig.producer
        .send({
          get acks() {
            shift += 10000
            return -1
          },
          topic: TOPIC,
          messages: MESSAGES,
        })
        .then(
          () => null,
          (failure) => failure
        )

      expect(error).toBeInstanceOf(KafkaJSDeliveryTimeout)
      expect(error.outcome).toBe('unsent')
      expect(rig.produced()).toEqual([])
    })

    test.each(PATHS)(
      'on %s each option is read once and converted once before admission, and never again across a retry',
      async (_, options) => {
        const log = []
        rig = await Rig.start({ ...options, retry: RETRY })
        logAdmission(log)
        const answer = rig.cluster.answerers.get('Produce')
        let answered = 0
        rig.cluster.answer('Produce', (fields, record) => {
          answered += 1
          const response = answer(fields, record)
          if (answered > 1) return response
          return {
            ...response,
            responses: response.responses.map((topic) => ({
              ...topic,
              partitions: topic.partitions.map((partition) => ({
                ...partition,
                errorCode: 19,
                baseOffset: '-1',
              })),
            })),
          }
        })

        // Awaited, not polled by turns: the retry waits on its real-time backoff timer.
        await expect(
          rig.producer.send(
            recorded(log, CompressionTypes.GZIP, { topic: TOPIC, messages: MESSAGES })
          )
        ).resolves.toEqual([expect.objectContaining({ topicName: TOPIC })])

        expect(answered).toBe(2)
        expect(rig.produced()).toHaveLength(2)
        expect(log).toEqual(READS)
      }
    )

    test.each(PATHS)(
      'on %s each option is read once and converted once before admission, and never again across a batch split',
      async (_, options) => {
        const log = []
        CompressionCodecs[CompressionTypes.Snappy] = () => ({
          compress: async ({ buffer }) => Buffer.concat([buffer, Buffer.alloc(buffer.length)]),
          decompress: async (buffer) => buffer,
        })
        rig = await Rig.start({ ...options, retry: RETRY }, { partitions: 3 })
        logAdmission(log)
        const messages = [0, 1, 2].flatMap((partition) =>
          Array.from({ length: 8 }, (_, i) => ({
            value: `${partition}-${i}`.padEnd(40000, 'x'),
            partition,
          }))
        )

        const state = await settled(
          rig.producer.send(recorded(log, CompressionTypes.Snappy, { topic: TOPIC, messages }))
        )

        expect(state.status).toBe('fulfilled')
        const produced = rig.produced()
        expect(produced.length).toBeGreaterThan(1)
        const counts = produced.flatMap(({ partitions }) => partitions.map(({ count }) => count))
        expect(counts.reduce((sum, count) => sum + count, 0)).toBe(24)
        expect(log).toEqual(READS)
      }
    )

    test('sendBatch reads each option and topicMessages once, and converts each option before admission', async () => {
      const log = []
      rig = await Rig.start()
      logAdmission(log)
      const request = Object.defineProperty(
        recorded(log, CompressionTypes.GZIP, {}),
        'topicMessages',
        {
          enumerable: true,
          get() {
            log.push('read topicMessages')
            return [{ topic: TOPIC, messages: MESSAGES }]
          },
        }
      )

      const state = await settled(rig.producer.sendBatch(request))

      expect(state.status).toBe('fulfilled')
      expect(log).toEqual([...READS.slice(0, 3), 'read topicMessages', ...READS.slice(3)])
    })
  })

  describe('the codec pinned at the call', () => {
    const MARK = Buffer.from('replaced-codec:')

    /** A gzip-slot codec distinct from the built-in one, whose output starts with `MARK`. */
    const replacement = () =>
      jest.fn(() => ({
        compress: async ({ buffer }) => Buffer.concat([MARK, buffer]),
        decompress: async (buffer) => buffer.subarray(MARK.length),
      }))

    test.each(PATHS)(
      'on %s a codec replaced between two sends to two partitions of one broker: each batch is grouped, planned and compressed by the codec of its own send',
      async (_, options) => {
        const capacity = jest.spyOn(RequestBudget.prototype, 'chunkCapacity')
        const planned = jest.spyOn(RequestBudget.prototype, 'batchBytes')
        const replaced = replacement()
        rig = await Rig.start({ ...options, linger: 60000 })
        const send = (partition) =>
          rig.producer.send({
            topic: TOPIC,
            compression: CompressionTypes.GZIP,
            messages: [{ value: VALUE, timestamp: 1000, partition }],
          })

        const first = send(0)
        CompressionCodecs[CompressionTypes.GZIP] = replaced
        const second = send(1)
        expect(replaced).not.toHaveBeenCalled()
        for (let i = 0; i < 2000 && capacity.mock.calls.length < 4; i += 1) await tick()
        expect(capacity).toHaveBeenCalledTimes(4)
        expect(rig.produced()).toEqual([])

        await rig.producer.flush()
        await expect(Promise.all([first, second])).resolves.toHaveLength(2)

        const [atFirstCall, atSecondCall, atFirstJoin, atSecondJoin] = capacity.mock.results.map(
          ({ value }) => value
        )
        expect(atFirstJoin).toBe(atFirstCall)
        expect(atSecondJoin).toBe(atSecondCall)
        expect(atFirstCall).not.toBe(atSecondCall)
        const plannedFor = (partition) =>
          planned.mock.results[
            planned.mock.calls.findIndex(([batch]) => batch.partition === partition)
          ].value
        expect(plannedFor(0)).toBeGreaterThan(plannedFor(1))

        const produced = rig.produced()
        expect(produced).toHaveLength(2)
        const batches = produced.flatMap(({ partitions }) => partitions)
        const own = (partition) => batches.find((batch) => batch.partition === partition)
        expect(batches.map(({ codec }) => codec)).toEqual([1, 1])
        expect(await carriesValue(own(0).body, 1)).toBe(true)
        expect(own(1).body.subarray(0, MARK.length)).toEqual(MARK)
        expect(replaced).toHaveBeenCalledTimes(1)
      }
    )

    test.each(PATHS)(
      'on %s a codec replaced between two sends to one partition: the second send starts its own batch',
      async (_, options) => {
        const replaced = replacement()
        rig = await Rig.start({ ...options, linger: 60000 })
        const send = () =>
          rig.producer.send({
            topic: TOPIC,
            compression: CompressionTypes.GZIP,
            messages: [{ value: VALUE, timestamp: 1000, partition: 0 }],
          })

        const first = send()
        CompressionCodecs[CompressionTypes.GZIP] = replaced
        const second = send()
        await rig.producer.flush()
        await expect(Promise.all([first, second])).resolves.toHaveLength(2)

        const batches = rig.produced().flatMap(({ partitions }) => partitions)
        expect(batches.map(({ count }) => count)).toEqual([1, 1])
        expect(await carriesValue(batches[0].body, 1)).toBe(true)
        expect(batches[1].body.subarray(0, MARK.length)).toEqual(MARK)
      }
    )

    test.each(PATHS)(
      'on %s a factory that needs the registry as its receiver is called with it for the batch of its send, after the registry entry is replaced',
      async (_, options) => {
        const receivers = []
        const factory = function () {
          receivers.push(this)
          return {
            compress: async ({ buffer }) => Buffer.concat([MARK, buffer]),
            decompress: async (buffer) => buffer.subarray(MARK.length),
          }
        }
        const replaced = replacement()
        rig = await Rig.start({ ...options, linger: 60000 })
        CompressionCodecs[CompressionTypes.GZIP] = factory
        const sent = rig.producer.send({
          topic: TOPIC,
          compression: CompressionTypes.GZIP,
          messages: [{ value: VALUE, timestamp: 1000, partition: 0 }],
        })
        CompressionCodecs[CompressionTypes.GZIP] = replaced
        await rig.producer.flush()
        await expect(sent).resolves.toHaveLength(1)

        expect(receivers.length).toBeGreaterThan(0)
        for (const receiver of receivers) expect(receiver === CompressionCodecs).toBe(true)
        expect(replaced).not.toHaveBeenCalled()
        const [{ partitions }] = rig.produced()
        expect(partitions[0].body.subarray(0, MARK.length)).toEqual(MARK)
      }
    )
  })

  describe('a transaction that ends while a send converts its options', () => {
    /** The Produce requests the cluster saw, whatever version the profile negotiates. */
    const produceRequests = () => rig.cluster.requests().filter(({ api }) => api === 'Produce')

    test.each(SENDS)(
      '%s is refused after the conversion: nothing admitted, charged or written',
      async (method, request) => {
        rig = await Rig.start({ transactionalId: 'converting' }, { profile: 'tv2' })
        const transaction = await rig.producer.transaction()
        let aborted = null
        const acks = {
          valueOf: () => {
            aborted = transaction.abort()
            return -1
          },
        }

        const error = await transaction[method](request(acks)).then(
          () => null,
          (failure) => failure
        )

        expect(error).toBeInstanceOf(KafkaJSNonRetriableError)
        expect(error.message).toBe('Cannot continue to use transaction once ended')
        await expect(aborted).resolves.toBeUndefined()
        expect(acquire).not.toHaveBeenCalled()
        expect(debit).not.toHaveBeenCalled()
        expect(produceRequests()).toEqual([])
        expect(transaction.isActive()).toBe(false)
      }
    )

    test.each(SENDS)(
      '%s of a transaction still open converts its options once and is written',
      async (method, request) => {
        rig = await Rig.start({ transactionalId: 'converting' }, { profile: 'tv2' })
        const transaction = await rig.producer.transaction()
        let conversions = 0
        const acks = {
          valueOf: () => {
            conversions += 1
            return -1
          },
        }

        await expect(transaction[method](request(acks))).resolves.toHaveLength(1)
        await transaction.commit()

        expect(conversions).toBe(1)
        expect(produceRequests()).toHaveLength(1)
      }
    )

    test('a second argument to the public send reaches no refusal', async () => {
      rig = await Rig.start()
      const refusal = jest.fn(() => new Error('refused by the caller'))

      await expect(
        rig.producer.send({ topic: TOPIC, messages: MESSAGES }, refusal)
      ).resolves.toHaveLength(1)

      expect(refusal).not.toHaveBeenCalled()
    })
  })

  describe.each(['tv1', 'tv2'])(
    'a transaction that ends while an offset call reads its input (%s)',
    (profile) => {
      const GROUP = 'reading-group'
      const ROWS = [{ topic: TOPIC, partitions: [{ partition: 0, offset: '5' }] }]
      /** The batch a consumer handler is running, whose offsets tie the transaction to it. */
      const BATCH = {
        topic: TOPIC,
        partition: 0,
        assignmentEpoch: null,
        acquireClock: 1,
        ownershipKey: 'reading',
        groupId: GROUP,
        acquisition: { acquiredAt: 0, changedAt: 0, recreatedAt: 0, soughtAt: 0, retired: false },
      }
      /** Each place the caller's own code runs while the call reads its input. */
      const SITES = [
        [
          'a getter of the offset list',
          (read) => ({
            consumerGroupId: GROUP,
            get topics() {
              read()
              return ROWS
            },
          }),
        ],
        [
          'a getter of the group metadata',
          (read) => ({
            consumerGroupMetadata: {
              groupId: GROUP,
              get generationId() {
                read()
                return 3
              },
              memberId: 'member',
              groupInstanceId: null,
            },
            topics: ROWS,
          }),
        ],
        [
          'a getter of a topic row',
          (read) => ({
            consumerGroupId: GROUP,
            topics: [
              {
                topic: TOPIC,
                get partitions() {
                  read()
                  return ROWS[0].partitions
                },
              },
            ],
          }),
        ],
        [
          'a getter of a partition row',
          (read) => ({
            consumerGroupId: GROUP,
            topics: [
              {
                topic: TOPIC,
                partitions: [
                  {
                    partition: 0,
                    get offset() {
                      read()
                      return '5'
                    },
                  },
                ],
              },
            ],
          }),
        ],
      ]
      let begin, hold, enlist, groups

      /** The offset requests the cluster saw. */
      const offsetRequests = () =>
        rig.cluster
          .requests()
          .filter(({ api }) => api === 'AddOffsetsToTxn' || api === 'TxnOffsetCommit')
          .map(({ api }) => api)

      beforeEach(() => {
        begin = jest.spyOn(OffsetOperations.prototype, 'begin')
        hold = jest.spyOn(TransactionOffsets.prototype, 'hold')
        enlist = jest.spyOn(TransactionOffsets.prototype, 'enlist')
        groups = jest.spyOn(Cluster.prototype, 'offsetOperations')
      })

      test.each(SITES)(
        '%s that aborts is refused after it was read: no fence, no input tie, no offset request',
        async (_, make) => {
          rig = await Rig.start({ transactionalId: 'reading' }, { profile })
          const transaction = await rig.producer.transaction()
          let aborted = null
          const read = () => {
            aborted ??= transaction.abort()
          }

          const error = await handlerContext
            .run(BATCH, () => transaction.sendOffsets(make(read)))
            .then(
              () => null,
              (failure) => failure
            )

          expect(aborted).not.toBeNull()
          expect(error).toBeInstanceOf(KafkaJSNonRetriableError)
          expect(error.message).toBe('Cannot continue to use transaction once ended')
          await expect(aborted).resolves.toBeUndefined()
          expect(begin).not.toHaveBeenCalled()
          expect(hold).not.toHaveBeenCalled()
          expect(enlist).not.toHaveBeenCalled()
          expect(groups).not.toHaveBeenCalled()
          expect(offsetRequests()).toEqual([])
          expect(transaction.isActive()).toBe(false)
        }
      )

      test('a getter that closes the producer is refused with the close error: no fence, no offset request', async () => {
        rig = await Rig.start({ transactionalId: 'reading' }, { profile })
        const transaction = await rig.producer.transaction()
        let closed = null

        const error = await handlerContext
          .run(BATCH, () =>
            transaction.sendOffsets({
              consumerGroupId: GROUP,
              get topics() {
                closed ??= rig.producer.disconnect({ timeout: 0 })
                return ROWS
              },
            })
          )
          .then(
            () => null,
            (failure) => failure
          )
        expect(closed).not.toBeNull()
        await closed

        expect(error).toBeInstanceOf(KafkaJSProducerClosedError)
        expect(begin).not.toHaveBeenCalled()
        expect(hold).not.toHaveBeenCalled()
        expect(enlist).not.toHaveBeenCalled()
        expect(groups).not.toHaveBeenCalled()
        expect(offsetRequests()).toEqual([])
      })

      test('a call whose reads leave the transaction open takes its fence, ties the batch and sends its offsets', async () => {
        rig = await Rig.start({ transactionalId: 'reading' }, { profile })
        const transaction = await rig.producer.transaction()
        let reads = 0

        let conversions = 0
        const partition = {
          valueOf() {
            if (++conversions !== 1) throw new Error('partition read twice')
            return 0
          },
        }
        await handlerContext.run(BATCH, () =>
          transaction.sendOffsets({
            consumerGroupId: GROUP,
            get topics() {
              reads += 1
              return [{ topic: TOPIC, partitions: [{ partition, offset: '5' }] }]
            },
          })
        )
        expect(reads).toBe(1)
        expect(conversions).toBe(1)
        expect(begin).toHaveBeenCalledTimes(1)
        expect(begin).toHaveBeenCalledWith([{ topic: TOPIC, partition: 0 }], { mutation: true })
        const [ledger] = begin.mock.contexts
        expect(ledger.openTickets).toBe(1)
        await transaction.commit()
        expect(ledger.openTickets).toBe(0)
        expect(hold).toHaveBeenCalledTimes(1)
        expect(enlist).toHaveBeenCalledTimes(1)
        expect(offsetRequests()).toEqual(
          profile === 'tv1' ? ['AddOffsetsToTxn', 'TxnOffsetCommit'] : ['TxnOffsetCommit']
        )
      })

      test('a wire field that starts graceful close takes no offset ticket or input dependency', async () => {
        rig = await Rig.start({ transactionalId: 'reading' }, { profile })
        const transaction = await rig.producer.transaction()
        const delivery = rig.cluster.holdReply({ api: 'Produce' })
        const sending = transaction.send({ topic: TOPIC, messages: MESSAGES })
        expect(await delivery.executed()).not.toBeNull()
        let closed
        const leaderEpoch = {
          valueOf() {
            closed = rig.producer.disconnect()
            return 1
          },
        }

        await expect(
          handlerContext.run(BATCH, () =>
            transaction.sendOffsets({
              consumerGroupId: GROUP,
              topics: [{ topic: TOPIC, partitions: [{ partition: 0, offset: '5', leaderEpoch }] }],
            })
          )
        ).rejects.toThrow('The producer is disconnecting')
        expect(closed).toBeDefined()
        expect(groups).not.toHaveBeenCalled()
        expect(begin).not.toHaveBeenCalled()
        expect(hold).not.toHaveBeenCalled()
        expect(enlist).not.toHaveBeenCalled()
        expect(offsetRequests()).toEqual([])
        delivery.deliver()
        await sending
        await closed
      })

      test('a throwing offset value takes no ticket and a later offset call succeeds', async () => {
        rig = await Rig.start({ transactionalId: 'reading' }, { profile })
        const transaction = await rig.producer.transaction()
        const error = new Error('offset cannot be converted')
        const offset = {
          valueOf() {
            throw error
          },
        }
        await expect(
          handlerContext.run(BATCH, () =>
            transaction.sendOffsets({
              consumerGroupId: GROUP,
              topics: [{ topic: TOPIC, partitions: [{ partition: 0, offset }] }],
            })
          )
        ).rejects.toBe(error)
        expect(groups).not.toHaveBeenCalled()
        expect(begin).not.toHaveBeenCalled()
        expect(hold).not.toHaveBeenCalled()
        expect(enlist).not.toHaveBeenCalled()
        expect(offsetRequests()).toEqual([])
        await transaction.sendOffsets({ consumerGroupId: GROUP, topics: ROWS })
        await transaction.commit()
        expect(begin).toHaveBeenCalledTimes(1)
      })
    }
  )

  describe('a producer that a send closes while it converts its options', () => {
    test.each(SENDS)(
      '%s is refused after the conversion: nothing admitted or written, idempotence kept across a reconnect',
      async (method, request) => {
        rig = await Rig.start()
        let closed = null
        const acks = {
          valueOf: () => {
            closed ??= rig.producer.disconnect({ timeout: 0 })
            return 1
          },
        }

        const error = await rig.producer[method](request(acks)).then(
          () => null,
          (failure) => failure
        )
        await closed

        expect(closed).not.toBeNull()
        expect(error).toBeInstanceOf(KafkaJSNonRetriableError)
        expect(error.message).toBe(
          "The producer is disconnecting; therefore, it can't safely accept messages anymore"
        )
        expect(acquire).not.toHaveBeenCalled()
        expect(debit).not.toHaveBeenCalled()
        expect(rig.produced()).toEqual([])
        expect(rig.producer.isIdempotent()).toBe(true)

        await rig.producer.connect()
        await expect(rig.producer[method](request(-1))).resolves.toHaveLength(1)
        expect(rig.producer.isIdempotent()).toBe(true)
        const produced = rig.produced()
        expect(produced).toHaveLength(1)
        expect(produced[0].acks).toBe(-1)
      }
    )
  })

  describe('a send that is refused turns idempotence off for nobody', () => {
    test.each([
      [
        'a record without a value',
        { topic: TOPIC, messages: [{ key: 'k' }] },
        `Invalid message without value for topic "${TOPIC}" at index 0`,
      ],
      [
        'a null record list',
        { topic: TOPIC, messages: null },
        `Invalid messages array [null] for topic "${TOPIC}"`,
      ],
    ])('%s with acks 1 is refused and the producer stays idempotent', async (_, send, message) => {
      rig = await Rig.start()

      await expect(rig.producer.send({ ...send, acks: 1 })).rejects.toThrow(message)

      expect(rig.producer.isIdempotent()).toBe(true)
      expect(rig.produced()).toEqual([])
    })

    test('a send with acks 1 on a disconnected producer is refused and the producer stays idempotent', async () => {
      rig = await Rig.start()
      await rig.producer.disconnect()

      await expect(
        rig.producer.send({ topic: TOPIC, messages: MESSAGES, acks: 1 })
      ).rejects.toThrow('The producer is disconnected')

      expect(rig.producer.isIdempotent()).toBe(true)
    })

    test('a send with acks 1 that is accepted still turns idempotence off', async () => {
      rig = await Rig.start()

      await rig.producer.send({ topic: TOPIC, messages: MESSAGES, acks: 1 })

      expect(rig.producer.isIdempotent()).toBe(false)
    })
  })

  describe('producer input and delivery boundaries', () => {
    /** @returns {object} the request taking these records through the named public method */
    const requestWith = (method, messages) =>
      method === 'send'
        ? { topic: TOPIC, messages }
        : { topicMessages: [{ topic: TOPIC, messages }] }

    test.each(SENDS)(
      '%s validates values before flushing or disabling idempotence',
      async (method) => {
        rig = await Rig.start({ linger: 60000 })
        const older = rig.producer.send({ topic: TOPIC, messages: MESSAGES })
        for (let turn = 0; turn < 2000 && debit.mock.calls.length === 0; turn++) await tick()
        expect(debit).toHaveBeenCalledTimes(1)
        const flush = jest.spyOn(Accumulator.prototype, 'flush')
        acquire.mockClear()
        const messages = [{ value: {} }]
        const request = requestWith(method, messages)

        await expect(rig.producer[method]({ ...request, acks: 1 })).rejects.toThrow('its value')
        expect(flush).not.toHaveBeenCalled()
        expect(acquire).not.toHaveBeenCalled()
        expect(rig.produced()).toEqual([])
        expect(rig.producer.isIdempotent()).toBe(true)
        await rig.producer.flush()
        await expect(older).resolves.toHaveLength(1)
        expect(rig.produced()).toHaveLength(1)
      }
    )

    test.each(SENDS)(
      '%s captures a timestamp conversion before transaction eligibility',
      async (method) => {
        rig = await Rig.start({ transactionalId: 'reading' }, { profile: 'tv2' })
        const transaction = await rig.producer.transaction()
        let aborted
        const timestamp = {
          valueOf() {
            aborted = transaction.abort()
            return 1
          },
        }
        const messages = [{ value: VALUE, timestamp }]
        const request = requestWith(method, messages)

        await expect(transaction[method](request)).rejects.toThrow('transaction once ended')
        expect(aborted).toBeDefined()
        await aborted
        expect(acquire).not.toHaveBeenCalled()
        expect(debit).not.toHaveBeenCalled()
        expect(rig.produced()).toEqual([])
        const next = await rig.producer.transaction()
        await expect(next.send({ topic: TOPIC, messages: MESSAGES })).resolves.toHaveLength(1)
        await next.commit()
      }
    )

    test.each(SENDS)(
      '%s refuses a timestamp that force-closes before admission',
      async (method) => {
        rig = await Rig.start()
        let closed
        const timestamp = {
          valueOf() {
            closed = rig.producer.disconnect({ timeout: 0 })
            return 1
          },
        }
        const request = requestWith(method, [{ value: VALUE, timestamp }])
        await expect(rig.producer[method]({ ...request, acks: 1 })).rejects.toThrow(
          'The producer is disconnecting'
        )
        expect(closed).toBeDefined()
        await closed
        expect(acquire).not.toHaveBeenCalled()
        expect(debit).not.toHaveBeenCalled()
        expect(rig.produced()).toEqual([])
        expect(rig.producer.isIdempotent()).toBe(true)
        await rig.producer.connect()
        await expect(rig.producer[method](requestWith(method, MESSAGES))).resolves.toHaveLength(1)
      }
    )

    const TIMESTAMP_THROWS = {
      valueOf: (thrown) => ({
        valueOf() {
          throw thrown
        },
      }),
      'Symbol.toPrimitive': (thrown) => ({
        [Symbol.toPrimitive]() {
          throw thrown
        },
      }),
      'fallback toString': (thrown) => ({
        valueOf() {
          return {}
        },
        toString() {
          throw thrown
        },
      }),
      'value getter': (thrown) => ({
        get value() {
          throw thrown
        },
      }),
    }

    test.each(
      SENDS.flatMap(([method]) => Object.keys(TIMESTAMP_THROWS).map((kind) => [method, kind]))
    )(
      '%s rejects with the error a timestamp %s throws and admits nothing',
      async (method, kind) => {
        rig = await Rig.start()
        const thrown = new Error('timestamp conversion failed')
        const timestamp = TIMESTAMP_THROWS[kind](thrown)

        await expect(
          rig.producer[method](requestWith(method, [{ value: VALUE, timestamp }]))
        ).rejects.toBe(thrown)
        expect(acquire).not.toHaveBeenCalled()
        expect(debit).not.toHaveBeenCalled()
        expect(rig.produced()).toEqual([])
        expect(rig.producer.isIdempotent()).toBe(true)
        await expect(rig.producer[method](requestWith(method, MESSAGES))).resolves.toHaveLength(1)
      }
    )

    test.each(SENDS)(
      '%s refuses a fractional object-conversion timestamp with no cause and admits nothing',
      async (method) => {
        rig = await Rig.start()
        const timestamp = { valueOf: () => 1.5 }
        const error = await rig.producer[method](
          requestWith(method, [{ value: VALUE, timestamp }])
        ).catch((failure) => failure)

        expect(error).toBeInstanceOf(KafkaJSInvalidConfigurationError)
        expect(error.cause).toBeUndefined()
        expect(acquire).not.toHaveBeenCalled()
        expect(debit).not.toHaveBeenCalled()
        expect(rig.produced()).toEqual([])
        expect(rig.producer.isIdempotent()).toBe(true)
        await expect(rig.producer[method](requestWith(method, MESSAGES))).resolves.toHaveLength(1)
      }
    )

    test.each(SENDS)(
      '%s keeps the error a timestamp valueOf throws after aborting the transaction',
      async (method) => {
        rig = await Rig.start({ transactionalId: 'abort-and-throw' }, { profile: 'tv2' })
        const transaction = await rig.producer.transaction()
        const sentinel = new Error('timestamp threw after abort')
        let aborted = null
        const timestamp = {
          valueOf() {
            aborted = transaction.abort()
            throw sentinel
          },
        }

        await expect(
          transaction[method](requestWith(method, [{ value: VALUE, timestamp }]))
        ).rejects.toBe(sentinel)
        expect(aborted).not.toBeNull()
        await expect(aborted).resolves.toBeUndefined()
        expect(transaction.isActive()).toBe(false)
        expect(acquire).not.toHaveBeenCalled()
        expect(debit).not.toHaveBeenCalled()
        expect(rig.produced()).toEqual([])
        const next = await rig.producer.transaction()
        await expect(next[method](requestWith(method, MESSAGES))).resolves.toHaveLength(1)
        await next.commit()
      }
    )

    test('sendOffsets keeps the error an offset getter throws after aborting the transaction', async () => {
      rig = await Rig.start({ transactionalId: 'offset-abort-and-throw' }, { profile: 'tv2' })
      const transaction = await rig.producer.transaction()
      const sentinel = new Error('offset getter threw after abort')
      let aborted = null
      const partition = {
        partition: 0,
        get offset() {
          aborted = transaction.abort()
          throw sentinel
        },
      }

      await expect(
        transaction.sendOffsets({
          consumerGroupId: 'group-a',
          topics: [{ topic: TOPIC, partitions: [partition] }],
        })
      ).rejects.toBe(sentinel)
      expect(aborted).not.toBeNull()
      await expect(aborted).resolves.toBeUndefined()
      expect(transaction.isActive()).toBe(false)
      expect(rig.cluster.requests().filter(({ api }) => api === 'TxnOffsetCommit')).toEqual([])
      const next = await rig.producer.transaction()
      await expect(
        next.sendOffsets({
          consumerGroupId: 'group-a',
          topics: [{ topic: TOPIC, partitions: [{ partition: 0, offset: '1' }] }],
        })
      ).resolves.toBeUndefined()
      await next.commit()
    })

    test.each([
      ['send', 'omitted', undefined],
      ['send', 'null', null],
      ['sendBatch', 'omitted', undefined],
      ['sendBatch', 'null', null],
      ['sendOffsets', 'omitted', undefined],
      ['sendOffsets', 'null', null],
    ])(
      '%s with %s request on an ended transaction rejects with the ended-transaction error',
      async (method, label, request) => {
        rig = await Rig.start({ transactionalId: 'ended-absent-input' }, { profile: 'tv2' })
        const transaction = await rig.producer.transaction()
        await transaction.abort()

        const call = label === 'omitted' ? transaction[method]() : transaction[method](request)
        const error = await call.catch((failure) => failure)
        expect(error).toBeInstanceOf(KafkaJSNonRetriableError)
        expect(error.message).toContain('Cannot continue to use transaction once ended')
        expect(acquire).not.toHaveBeenCalled()
        expect(debit).not.toHaveBeenCalled()
        expect(rig.produced()).toEqual([])
        expect(rig.cluster.requests().filter(({ api }) => api === 'TxnOffsetCommit')).toEqual([])
      }
    )

    const RECORD_FIELDS = {
      key: 'k',
      value: VALUE,
      headers: { name: 'v' },
      partition: 0,
      timestamp: 1000,
    }
    const GETTER_CASES = SENDS.flatMap(([method]) =>
      Object.keys(RECORD_FIELDS).flatMap((field) =>
        ['throw', 'abort', 'force-close', 'graceful close'].map((action) => [method, field, action])
      )
    )

    test.each(GETTER_CASES)(
      '%s refuses a %s getter that initiates %s',
      async (method, field, action) => {
        const transactional = action === 'abort'
        rig = await Rig.start(transactional ? { transactionalId: 'reading' } : {}, {
          profile: 'tv2',
        })
        const transaction = transactional ? await rig.producer.transaction() : null
        const owner = transaction ?? rig.producer
        const error = new Error('getter failed')
        let ended
        let reads = 0
        const message = Object.defineProperty({ value: VALUE }, field, {
          enumerable: true,
          get() {
            reads += 1
            if (action === 'throw') throw error
            ended = transactional
              ? transaction.abort()
              : rig.producer.disconnect(action === 'force-close' ? { timeout: 0 } : undefined)
            return RECORD_FIELDS[field]
          },
        })
        const sent = owner[method](requestWith(method, [message]))
        const reason = transactional ? 'transaction once ended' : 'The producer is disconnecting'
        if (action === 'throw') {
          await expect(sent).rejects.toBe(error)
        } else {
          await expect(sent).rejects.toThrow(reason)
          expect(ended).toBeDefined()
          await ended
        }
        expect(reads).toBe(1)
        expect(acquire).not.toHaveBeenCalled()
        expect(debit).not.toHaveBeenCalled()
        expect(rig.produced()).toEqual([])
        if (action === 'force-close' || action === 'graceful close') await rig.producer.connect()
        await expect(rig.producer[method](requestWith(method, MESSAGES))).resolves.toHaveLength(1)
      }
    )

    /**
     * Waits turn by turn, without advancing fake time, until the predicate holds. Real codecs and
     * the zlib pool finish on their own schedule, so no turn count is a safe bound. The wait ends
     * at a real deadline (`AbortSignal.timeout` is not faked) and throws, so a regression fails
     * fast and the loop does not keep spinning into later tests.
     *
     * @param {() => boolean} predicate
     * @param {number} [ms] real-time budget, well below the test timeout
     * @returns {Promise<void>}
     * @throws {Error} when the predicate is still false after `ms`
     */
    const waitFor = async (predicate, ms = 20000) => {
      const stop = AbortSignal.timeout(ms)
      while (!predicate()) {
        if (stop.aborted) throw new Error(`waitFor: ${predicate} still false after ${ms} ms`)
        await tick()
      }
    }

    /** Asserts that the admission owner has retired every hold and debit. */
    const expectReleased = async () => {
      const [admission] = acquire.mock.contexts
      expect(admission).toBeDefined()
      await waitFor(
        () => admission.reserved === 0 && admission.waitingBytes === 0 && admission.debts === 0
      )
    }

    /** Counts real Produce writes for both named and topic-ID request versions. */
    const produceRequests = () => rig.cluster.requests().filter(({ api }) => api === 'Produce')

    /** Parks one custom compressor until the test releases it. */
    const holdCodec = () => {
      let release
      let finish
      const pending = new Promise((resolve) => {
        release = resolve
      })
      const finished = new Promise((resolve) => {
        finish = resolve
      })
      const compress = jest.fn(async (encoder) => {
        await pending
        try {
          return await gzip.compress(encoder)
        } finally {
          finish()
        }
      })
      CompressionCodecs[CompressionTypes.GZIP] = () => ({ ...gzip, compress })
      return { compress, release, finished }
    }

    /**
     * Parks the first Produce request that carries a record whose value contains `marker` before
     * it reaches its connection, so it holds no place in any write order until `release()`.
     * @param {string} marker
     * @returns {{ entered: () => boolean, release: () => void }}
     */
    const parkProduceOf = (marker) => {
      let release
      const parked = new Promise((resolve) => {
        release = resolve
      })
      let entered = false
      const produce = Broker.prototype.produce
      jest.spyOn(Broker.prototype, 'produce').mockImplementation(function (request) {
        const carries = request.topicData.some(({ partitions }) =>
          partitions.some(({ messages }) =>
            messages.some(({ value }) => String(value).includes(marker))
          )
        )
        if (entered || !carries) return produce.call(this, request)
        entered = true
        return parked.then(() => produce.call(this, request))
      })
      return { entered: () => entered, release: () => release() }
    }

    const compressed = compression(CompressionTypes.GZIP)()
    const externalActions = ['abort', 'force-close', 'commit', 'graceful close']

    /** Starts the operation as an independent caller while one of its sends waits. */
    const endFromOutside = (transaction, action) => {
      if (action === 'abort') return transaction.abort()
      if (action === 'commit') return transaction.commit()
      return rig.producer.disconnect(action === 'force-close' ? { timeout: 0 } : undefined)
    }

    /** @returns {boolean} whether the end drops a send queued or on a request not yet written */
    const dropsUnwritten = (action) => action === 'abort' || action === 'force-close'

    /**
     * @returns {boolean} whether the end also drops a send still being admitted or routed: both
     *   abort and force-close cancel accepted sends before they reach a batch
     */
    const dropsUnqueued = (action) => action === 'abort' || action === 'force-close'

    /** @returns {boolean} whether the end closes the producer and its connections with it */
    const closes = (action) => action.endsWith('close')

    /**
     * Timers left after an end that keeps the producer open, relative to the count before it: the
     * bootstrap connection closes with the first image (-1), and the leader connection opens only
     * when a send is written (+1), which abort never does and commit always does.
     */
    const timerChange = { abort: -1, commit: 0 }

    test.each([
      ['explicit plain', { idempotent: false }, -1, false],
      ['downgraded', {}, 1, false],
      ['idempotent', {}, -1, true],
    ])(
      'writes valid uncompressed and custom-compressed Produce on the %s path',
      async (_, options, acks, idempotent) => {
        rig = await Rig.start(options)
        const compress = jest.fn((encoder) => gzip.compress(encoder))
        CompressionCodecs[CompressionTypes.GZIP] = () => ({ ...gzip, compress })
        await expect(
          rig.producer.send({ topic: TOPIC, messages: MESSAGES, acks })
        ).resolves.toHaveLength(1)
        expect(rig.producer.isIdempotent()).toBe(idempotent)
        await expect(
          rig.producer.send({ topic: TOPIC, messages: MESSAGES, ...compressed })
        ).resolves.toHaveLength(1)

        const batches = rig.produced().flatMap(({ partitions }) => partitions)
        expect(batches.map(({ codec, count }) => [codec, count])).toEqual([
          [0, 1],
          [1, 1],
        ])
        for (const { codec, body } of batches) expect(await carriesValue(body, codec)).toBe(true)
        expect(compress).toHaveBeenCalledTimes(1)
        await expectReleased()
      }
    )

    test.each([
      ['send', 'callable'],
      ['send', 'class instance'],
      ['sendBatch', 'callable'],
      ['sendBatch', 'Proxy'],
    ])('%s captures each field of a %s record before admission', async (method, shape) => {
      rig = await Rig.start({ transactionalId: 'record-shapes' }, { profile: 'tv2' })
      const transaction = await rig.producer.transaction()
      let reads = 0
      let entryReads = 0
      let nestedAbort
      const value = () => {
        if (++reads > 1) nestedAbort = transaction.abort()
        return VALUE
      }
      class Record {
        get value() {
          return value()
        }
      }
      const message =
        shape === 'callable'
          ? Object.defineProperty(() => {}, 'value', { get: value })
          : shape === 'Proxy'
            ? new Proxy(new Record(), {})
            : new Record()
      const entry = Object.defineProperties(() => {}, {
        topic: { get: () => TOPIC },
        messages: {
          get() {
            ++entryReads
            return [message]
          },
        },
      })
      const request =
        method === 'send' ? requestWith(method, [message]) : { topicMessages: [entry] }

      await expect(transaction[method](request)).resolves.toHaveLength(1)
      expect(reads).toBe(1)
      expect(entryReads).toBe(method === 'send' ? 0 : 1)
      expect(nestedAbort).toBeUndefined()
      await transaction.commit()
      expect(produceRequests()).toHaveLength(1)
      await expectReleased()
    })

    test('keeps the partitioner view private and encodes the charged records in order', async () => {
      const views = []
      const wrap = jest.spyOn(DeliveryCallbacks.prototype, 'partitioner')
      rig = await Rig.start({
        linger: 60000,
        createPartitioner:
          () =>
          ({ message }) => {
            views.push(message)
            Reflect.set(message, 'value', 'changed')
            Reflect.set(message.headers, 'marker', 'changed')
            Reflect.set(message.headers.marker, 0, 'changed')
            return 0
          },
      })
      const messages = [
        {
          key: 'first-key',
          value: 'first-record',
          headers: { marker: ['first-header', 'first-again'] },
          timestamp: 1000,
        },
        {
          key: 'second-key',
          value: 'second-record',
          headers: { marker: ['second-header', 'second-again'] },
          timestamp: 1000,
        },
      ]
      const sent = rig.producer.send({ topic: TOPIC, messages })
      await waitFor(() => views.length === 2)
      // The retained views are tried while the batch still lingers, before anything is encoded.
      expect(views.every((view) => Object.isFrozen(view) && Object.isFrozen(view.headers))).toBe(
        true
      )
      expect(Reflect.set(views[0], 'value', 'late change')).toBe(false)
      expect(Reflect.set(views[1].headers, 'marker', 'late change')).toBe(false)
      expect(Reflect.set(views[1].headers.marker, 1, 'late change')).toBe(false)
      expect(views[1].value).toBe('second-record')
      expect(rig.produced()).toEqual([])
      await rig.producer.flush()
      await expect(sent).resolves.toHaveLength(1)

      const [{ batch, count }] = rig.produced().flatMap(({ partitions }) => partitions)
      expect(count).toBe(2)
      const { records: written } = await RecordBatchDecoder(new Decoder(batch))
      expect(
        written.map(({ key, value, headers }) => ({
          key: String(key),
          value: String(value),
          marker: headers.marker.map(String),
        }))
      ).toEqual([
        { key: 'first-key', value: 'first-record', marker: ['first-header', 'first-again'] },
        { key: 'second-key', value: 'second-record', marker: ['second-header', 'second-again'] },
      ])
      const HELD_RECORD = 64
      const HELD_HEADER = 16
      const fieldBytes = (text) => 1 + Buffer.byteLength(text)
      const recordCharge = ({ key, value, headers }) =>
        RECORD_OVERHEAD +
        HELD_RECORD +
        fieldBytes(key) +
        fieldBytes(value) +
        headers.marker.reduce(
          (sum, header) => sum + HELD_HEADER + fieldBytes('marker') + fieldBytes(header),
          0
        ) +
        1
      const expectedCharge = SEND_CHARGE + recordCharge(messages[0]) + recordCharge(messages[1])
      expect(expectedCharge).toBe(1900)
      expect(debit).toHaveBeenCalledTimes(1)
      expect(debit).toHaveBeenCalledWith(BATCH_DEBIT)
      expect(acquire.mock.calls[0][0]).toBe(expectedCharge)
      await expectReleased()
      await rig.close()

      wrap.mockClear()
      rig = await Rig.start()
      await expect(rig.producer.send({ topic: TOPIC, messages })).resolves.toHaveLength(1)
      expect(wrap).not.toHaveBeenCalled()
      await expectReleased()
    })

    test('keeps partitioner Buffer views unbranded across prototype mutation and resubmission, and refuses an unreadable view before the partitioner', async () => {
      const views = []
      rig = await Rig.start({
        linger: 60000,
        createPartitioner:
          () =>
          ({ message }) => {
            views.push(message)
            return 0
          },
      })

      const lingerValue = Buffer.from('linger-bytes')
      const lingerSent = rig.producer.send({
        topic: TOPIC,
        messages: [{ value: lingerValue, timestamp: 1000 }],
      })
      await waitFor(() => views.length === 1)
      expect(views[0].value).not.toBe(lingerValue)
      expect(Buffer.isBuffer(views[0].value)).toBe(true)
      Object.setPrototypeOf(views[0].value, Uint8Array.prototype)
      expect(rig.produced()).toEqual([])
      await rig.producer.flush()
      await expect(lingerSent).resolves.toHaveLength(1)

      const resizable = new ArrayBuffer(16384, { maxByteLength: 32768 })
      const oneByte = new Uint8Array(resizable, 0, 1)
      oneByte[0] = 0x5a
      Object.setPrototypeOf(oneByte, Buffer.prototype)
      const firstResizable = rig.producer.send({
        topic: TOPIC,
        messages: [{ value: oneByte, timestamp: 1000 }],
      })
      await waitFor(() => views.length === 2)
      const retained = views[1].value
      expect(retained).not.toBe(oneByte)
      expect(retained.buffer).not.toBe(resizable)
      expect(retained.buffer.byteLength).toBe(1)
      await rig.producer.flush()
      await expect(firstResizable).resolves.toHaveLength(1)

      Object.defineProperty(retained, 'length', {
        get() {
          throw new Error('retained length getter must not run')
        },
      })
      const resubmitted = rig.producer.send({
        topic: TOPIC,
        messages: [{ value: retained, timestamp: 1000 }],
      })
      await rig.producer.flush()
      await expect(resubmitted).resolves.toHaveLength(1)

      const revokedStore = new ArrayBuffer(16, { maxByteLength: 32 })
      const revokedView = new Uint8Array(revokedStore, 4, 4)
      Object.setPrototypeOf(revokedView, Buffer.prototype)
      revokedStore.resize(2)
      const revokedError = await rig.producer
        .send({
          topic: TOPIC,
          messages: [{ value: revokedView, timestamp: 1000 }],
        })
        .catch((error) => error)
      expect(revokedError).toBeInstanceOf(KafkaJSInvalidConfigurationError)
      expect(revokedError.message).toBe('A Buffer changed size while its send was being read')
      expect(views).toHaveLength(3)
      revokedStore.resize(32)
      await rig.producer.flush()
      expect(views).toHaveLength(3)

      const batches = rig.produced().flatMap(({ partitions }) => partitions)
      expect(batches).toHaveLength(3)
      const decoded = await Promise.all(
        batches.map(async ({ batch }) => {
          const { records } = await RecordBatchDecoder(new Decoder(batch))
          return records.map(({ value }) => String(value))
        })
      )
      expect(decoded).toEqual([['linger-bytes'], ['Z'], ['Z']])
      await expectReleased()
    })

    test('refuses a Buffer that becomes unreadable after the call when routing reads it, before the partitioner runs, and releases its charge', async () => {
      const seen = []
      rig = await Rig.start({
        linger: 60000,
        createPartitioner:
          () =>
          ({ message }) => {
            seen.push(message)
            return 0
          },
      })
      const store = new ArrayBuffer(16)
      const view = new Uint8Array(store, 4, 4)
      Object.setPrototypeOf(view, Buffer.prototype)

      const sent = rig.producer.send({ topic: TOPIC, messages: [{ value: view, timestamp: 1000 }] })
      structuredClone(store, { transfer: [store] })
      const refusal = await sent.catch((error) => error)

      expect(refusal).toBeInstanceOf(KafkaJSInvalidConfigurationError)
      expect(refusal.message).toBe('A Buffer changed size while its send was being read')
      expect(seen).toEqual([])
      await rig.producer.flush()
      expect(rig.produced()).toEqual([])
      await expectReleased()
    })

    test('reports an unreadable Buffer ahead of the disconnected-producer refusal, as it does a throwing getter, but not an unencodable value', async () => {
      rig = await Rig.start()
      await rig.producer.disconnect()
      const store = new ArrayBuffer(16, { maxByteLength: 32 })
      const view = new Uint8Array(store, 4, 4)
      Object.setPrototypeOf(view, Buffer.prototype)
      store.resize(2)

      const unreadable = await rig.producer
        .send({ topic: TOPIC, messages: [{ value: view }] })
        .catch((error) => error)
      expect(unreadable).toBeInstanceOf(KafkaJSInvalidConfigurationError)
      expect(unreadable.message).toBe('A Buffer changed size while its send was being read')

      const throwing = new Error('getter threw')
      await expect(
        rig.producer.send({
          topic: TOPIC,
          messages: [
            {
              get value() {
                throw throwing
              },
            },
          ],
        })
      ).rejects.toBe(throwing)

      await expect(rig.producer.send({ topic: TOPIC, messages: [{ value: 42 }] })).rejects.toThrow(
        'The producer is disconnected'
      )
    })

    test.each(['partitioner throw', 'partitioner rejection', 'codec throw', 'codec rejection'])(
      'isolates a %s between successful sends to the same partition',
      async (failure) => {
        const error = new KafkaJSNonRetriableError('extension failed')
        const options = { idempotent: false, maxInFlightRequests: 1, batchSize: 1 }
        const partitionerFailure = failure.startsWith('partitioner')
        if (partitionerFailure) {
          options.createPartitioner =
            () =>
            ({ message }) => {
              if (message.value === 'bad') {
                if (failure === 'partitioner throw') throw error
                return Promise.reject(error)
              }
              return 0
            }
        } else {
          CompressionCodecs[CompressionTypes.GZIP] = () => ({
            ...gzip,
            compress() {
              if (failure === 'codec throw') throw error
              return Promise.reject(error)
            },
          })
        }
        rig = await Rig.start(options)
        const send = (value, extra = {}) =>
          rig.producer.send({ topic: TOPIC, messages: [{ value, partition: 0 }], ...extra })
        const first = send('first')
        const failed = send('bad', partitionerFailure ? {} : compressed)
        const last = send('last')
        await expect(failed).rejects.toThrow(
          failure === 'partitioner rejection' ? 'Invalid partition' : 'extension failed'
        )
        await expect(Promise.all([first, last])).resolves.toHaveLength(2)
        const batches = rig.produced().flatMap(({ partitions }) => partitions)
        expect(batches.map(({ count }) => count)).toEqual([1, 1])
        expect(batches[0].body.toString()).toContain('first')
        expect(batches[1].body.toString()).toContain('last')
        await expectReleased()
      }
    )

    /** How many requests of `api` the cluster was sent. */
    const apiCount = (api) => rig.cluster.requests().filter((request) => request.api === api).length

    /**
     * Answers each Produce partition with `errorOf()`'s code, called once per partition in order.
     * @param {() => number} errorOf
     */
    const answerProduce = (errorOf) =>
      rig.cluster.answer('Produce', ({ topics }) => ({
        responses: topics.map(({ partitions: entries, ...key }) => ({
          ...key,
          partitions: entries.map(({ partition }) => ({
            partition,
            errorCode: errorOf(),
            baseOffset: '0',
            logAppendTime: '-1',
            logStartOffset: '0',
            leader: null,
          })),
        })),
        nodeEndpoints: [],
        throttleTime: 0,
      }))

    test.each([
      ['46 (DUPLICATE_SEQUENCE_NUMBER)', 46],
      ['90 (PRODUCER_FENCED)', 90],
      ['6 (NOT_LEADER_OR_FOLLOWER)', 6],
    ])(
      'an idempotent send whose codec rejects with code %s fails with that error and writes nothing',
      async (_, code) => {
        const thrown = Object.assign(new Error('codec failed'), { code })
        CompressionCodecs[CompressionTypes.GZIP] = () => ({
          ...gzip,
          compress: () => Promise.reject(thrown),
        })
        rig = await Rig.start()
        const bad = { topic: TOPIC, messages: [{ value: 'bad-record', partition: 0 }] }

        await expect(rig.producer.send({ ...bad, ...compressed })).rejects.toBe(thrown)
        expect(rig.produced()).toEqual([])
        await expect(
          rig.producer.send({ topic: TOPIC, messages: [{ value: VALUE, partition: 0 }] })
        ).resolves.toEqual([expect.objectContaining({ partition: 0 })])
        const [written] = rig.produced().flatMap(({ partitions }) => partitions)
        // The failed batch gave its range back: the next one starts at 0, with no epoch bump.
        expect(written).toMatchObject({ partition: 0, sequence: 0, count: 1 })
        expect(written.body.includes(Buffer.from(VALUE))).toBe(true)
        expect(written.body.includes(Buffer.from('bad-record'))).toBe(false)
        expect(apiCount('InitProducerId')).toBe(1)
        expect(rig.producer.isIdempotent()).toBe(true)
        await expectReleased()
      }
    )

    test.each(PATHS)(
      'on %s a codec failure fails only its own batch; the batch sharing its request is written once',
      async (_, options) => {
        const thrown = new Error('codec failed for one batch')
        const seen = []
        CompressionCodecs[CompressionTypes.GZIP] = () => ({
          ...gzip,
          compress(encoder, ...rest) {
            const bad = encoder.buffer.includes(Buffer.from('bad-record'))
            seen.push(bad ? 'bad' : 'good')
            return bad ? Promise.reject(thrown) : gzip.compress(encoder, ...rest)
          },
        })
        const produce = jest.spyOn(Broker.prototype, 'produce')
        rig = await Rig.start({ ...options, linger: 60000 })
        const send = (value, partition) =>
          rig.producer.send({ topic: TOPIC, messages: [{ value, partition }], ...compressed })
        const good = send(VALUE, 0)
        const bad = send('bad-record', 1).catch((error) => error)
        await waitFor(() => debit.mock.calls.length === 2)
        await rig.producer.flush()

        expect(await bad).toBe(thrown)
        await expect(good).resolves.toEqual([expect.objectContaining({ partition: 0 })])
        const attempts = produce.mock.calls.map(([{ topicData }]) =>
          topicData.flatMap(({ partitions }) => partitions.map(({ partition }) => partition))
        )
        // Both batches shared the first request; the good one alone went out again.
        expect(attempts).toEqual([[0, 1], [0]])
        expect(seen).toEqual(['good', 'bad', 'good'])
        const batches = rig.produced().flatMap(({ partitions }) => partitions)
        expect(batches.map(({ partition, count }) => [partition, count])).toEqual([[0, 1]])
        expect(await carriesValue(batches[0].body, CompressionTypes.GZIP)).toBe(true)
        await expectReleased()
      }
    )

    test.each(PATHS)(
      'on %s a codec returning a detached Buffer fails only its own batch; the batch sharing its request is written once',
      async (_, options) => {
        const seen = []
        CompressionCodecs[CompressionTypes.GZIP] = () => ({
          ...gzip,
          async compress(encoder, ...rest) {
            const bad = encoder.buffer.includes(Buffer.from('bad-record'))
            seen.push(bad ? 'bad' : 'good')
            const result = await gzip.compress(encoder, ...rest)
            if (!bad) return result
            const store = new ArrayBuffer(result.length)
            const detached = Buffer.from(store)
            result.copy(detached)
            structuredClone(store, { transfer: [store] })
            return detached
          },
        })
        const produce = jest.spyOn(Broker.prototype, 'produce')
        rig = await Rig.start({ ...options, linger: 60000 })
        const send = (value, partition) =>
          rig.producer.send({ topic: TOPIC, messages: [{ value, partition }], ...compressed })
        const good = send(VALUE, 0)
        const bad = send('bad-record', 1).catch((error) => error)
        await waitFor(() => debit.mock.calls.length === 2)
        await rig.producer.flush()

        const refusal = await bad
        expect(refusal).toBeInstanceOf(KafkaJSInvalidConfigurationError)
        expect(refusal.message).toBe('A Buffer changed size while its send was being read')
        await expect(good).resolves.toEqual([expect.objectContaining({ partition: 0 })])
        const attempts = produce.mock.calls.map(([{ topicData }]) =>
          topicData.flatMap(({ partitions }) => partitions.map(({ partition }) => partition))
        )
        expect(attempts).toEqual([[0, 1], [0]])
        expect(seen).toEqual(['good', 'bad', 'good'])
        const batches = rig.produced().flatMap(({ partitions }) => partitions)
        expect(batches.map(({ partition, count }) => [partition, count])).toEqual([[0, 1]])
        await expectReleased()
      }
    )

    test('on the plain path a later send to the same partition waits for a surviving batch after a sibling codec failure', async () => {
      let rejectBad
      const badParked = new Promise((_, reject) => {
        rejectBad = reject
      })
      const thrown = new Error('sibling codec failed')
      let badEntered = false
      CompressionCodecs[CompressionTypes.GZIP] = () => ({
        ...gzip,
        async compress(encoder, ...rest) {
          if (encoder.buffer.includes(Buffer.from('bad-b'))) {
            badEntered = true
            await badParked
          }
          return gzip.compress(encoder, ...rest)
        },
      })
      rig = await Rig.start({ idempotent: false, linger: 60000 })
      const goodA = rig.producer.send({
        topic: TOPIC,
        messages: [{ value: 'good-a', partition: 0 }],
        ...compressed,
      })
      const badB = rig.producer
        .send({
          topic: TOPIC,
          messages: [{ value: 'bad-b', partition: 1 }],
          ...compressed,
        })
        .catch((error) => error)
      await waitFor(() => debit.mock.calls.length === 2)
      const firstFlush = rig.producer.flush()
      await waitFor(() => badEntered)

      // later-c follows good-a in the connection's write order while good-a is being encoded.
      const produce = jest.spyOn(Broker.prototype, 'produce')
      const laterC = rig.producer.send({
        topic: TOPIC,
        messages: [{ value: 'later-c', partition: 0 }],
      })
      await waitFor(() => debit.mock.calls.length === 3)
      const secondFlush = rig.producer.flush()
      await waitFor(() => produce.mock.calls.length === 1)
      expect(rig.produced()).toEqual([])

      // good-a's request fails unwritten, so later-c is refused at its write and goes again
      // once good-a, sent again, is written.
      rejectBad(thrown)
      expect(await badB).toBe(thrown)
      await expect(Promise.all([goodA, laterC, firstFlush, secondFlush])).resolves.toBeDefined()
      expect(produce.mock.calls.map(partitionsOf)).toEqual([[0], [0], [0]])

      const p0Batches = rig
        .produced()
        .flatMap(({ partitions }) => partitions)
        .filter(({ partition }) => partition === 0)
      expect(p0Batches).toHaveLength(2)
      const decoded = []
      for (const { batch } of p0Batches) {
        const { records } = await RecordBatchDecoder(new Decoder(batch))
        decoded.push(...records.map(({ value }) => String(value)))
      }
      expect(decoded).toEqual(['good-a', 'later-c'])
      await expectReleased()
    })

    test('on the plain path a blocked partition does not delay a grouped sibling partition or re-encode it', async () => {
      jest.useFakeTimers({ doNotFake: ['nextTick', 'setImmediate', 'queueMicrotask'] })
      let releaseFirst
      let firstEntered = false
      const firstParked = new Promise((resolve) => {
        releaseFirst = resolve
      })
      const codecCalls = { 'p0-first': 0, 'p0-second': 0, 'p1-sibling': 0 }
      CompressionCodecs[CompressionTypes.GZIP] = () => ({
        ...gzip,
        async compress(encoder, ...rest) {
          for (const marker of Object.keys(codecCalls)) {
            if (encoder.buffer.includes(Buffer.from(marker))) codecCalls[marker] += 1
          }
          if (encoder.buffer.includes(Buffer.from('p0-first'))) {
            firstEntered = true
            await firstParked
          }
          return gzip.compress(encoder, ...rest)
        },
      })
      // Park the first partition-0 batch on node 1, then move partition 0 to node 0 through the
      // idle node 0 broker so the grouped send targets one free broker while partition 0 stays
      // blocked.
      const nodes = [
        { id: 0, host: 'node0', port: 9092 },
        { id: 1, host: 'node1', port: 9093 },
      ]
      let p0Leader = 1
      const cluster = producerScript(createScriptedCluster({ nodes }), {
        topic: TOPIC,
        partitions: 2,
      })
      cluster.answer('Metadata', () => ({
        brokers: nodes.map(({ id, host, port }) => ({
          nodeId: id,
          host,
          port,
          rack: null,
        })),
        controllerId: 0,
        topics: [
          {
            errorCode: 0,
            name: TOPIC,
            topicId: TOPIC_ID,
            isInternal: false,
            topicAuthorizedOperations: -2147483648,
            partitions: [
              {
                errorCode: 0,
                partitionIndex: 0,
                leaderId: p0Leader,
                leaderEpoch: p0Leader === 1 ? 5 : 6,
                replicas: [0, 1],
                isr: [0, 1],
                offlineReplicas: [],
              },
              {
                errorCode: 0,
                partitionIndex: 1,
                leaderId: 0,
                leaderEpoch: 5,
                replicas: [0, 1],
                isr: [0, 1],
                offlineReplicas: [],
              },
            ],
          },
        ],
      }))
      const clusterConnect = jest.spyOn(Cluster.prototype, 'connect')
      const producer = new Kafka(cluster.kafkaOptions()).producer({
        idempotent: false,
        linger: 60000,
      })
      await producer.connect()
      rig = new Rig(cluster, producer)
      const [clientCluster] = clusterConnect.mock.contexts
      expect(clientCluster).toBeDefined()

      try {
        const p0First = rig.producer.send({
          topic: TOPIC,
          messages: [{ value: 'p0-first', partition: 0 }],
          ...compressed,
        })
        p0First.catch(() => {})
        await waitFor(() => debit.mock.calls.length === 1)
        const firstFlush = rig.producer.flush()
        firstFlush.catch(() => {})
        await waitFor(() => firstEntered)

        p0Leader = 0
        jest
          .spyOn(clientCluster.brokerPool, 'findConnectedBroker')
          .mockImplementationOnce(() => clientCluster.findBroker({ nodeId: '0' }))
        const refreshed = clientCluster.refreshMetadata()
        refreshed.catch(() => {})
        await expect(outcome(refreshed)).resolves.toMatchObject({ status: 'fulfilled' })
        expect(Number(clientCluster.cachedLeader(TOPIC, 0))).toBe(0)
        expect(Number(clientCluster.cachedLeader(TOPIC, 1))).toBe(0)

        const grouped = rig.producer.send({
          topic: TOPIC,
          messages: [
            { value: 'p0-second', partition: 0 },
            { value: 'p1-sibling', partition: 1 },
          ],
          ...compressed,
        })
        grouped.catch(() => {})
        await waitFor(() => debit.mock.calls.length === 3)
        const secondFlush = rig.producer.flush()
        secondFlush.catch(() => {})

        await waitFor(() => rig.produced().length === 1)
        const [written] = rig.produced().flatMap(({ partitions }) => partitions)
        expect(written.partition).toBe(1)
        const { records: p1Records } = await RecordBatchDecoder(new Decoder(written.batch))
        expect(p1Records.map(({ value }) => String(value))).toEqual(['p1-sibling'])
        expect(codecCalls).toEqual({ 'p0-first': 1, 'p0-second': 0, 'p1-sibling': 1 })

        releaseFirst()
        await expect(
          Promise.all([p0First, grouped, firstFlush, secondFlush])
        ).resolves.toBeDefined()

        expect(
          produceRequests().map(({ node, fields }) => [
            node,
            fields.topics.flatMap(({ partitions }) => partitions.map(({ partition }) => partition)),
          ])
        ).toEqual([
          [0, [1]],
          [1, [0]],
          [0, [0]],
        ])
        const p0Batches = rig
          .produced()
          .flatMap(({ partitions }) => partitions)
          .filter(({ partition }) => partition === 0)
        expect(p0Batches).toHaveLength(2)
        const decoded = []
        for (const { batch } of p0Batches) {
          const { records } = await RecordBatchDecoder(new Decoder(batch))
          decoded.push(...records.map(({ value }) => String(value)))
        }
        expect(new Set(decoded)).toEqual(new Set(['p0-first', 'p0-second']))
        expect(codecCalls).toEqual({ 'p0-first': 1, 'p0-second': 1, 'p1-sibling': 1 })
        await expectReleased()
      } finally {
        releaseFirst()
      }
    })

    /** @param {object[]} call a `Broker#produce` spy call @returns {number[]} its partitions */
    const partitionsOf = ([{ topicData }]) =>
      topicData.flatMap(({ partitions }) => partitions.map(({ partition }) => partition))

    /**
     * Sends `messages` and hands their batches on with `flush()` once the accumulator holds them.
     * @param {object[]} messages
     * @param {number} batches how many batches the accumulator has opened by then
     * @param {object} [extra] more send fields
     * @returns {Promise<{ sending: Promise<object[]>, flushed: Promise<void> }>}
     */
    const sendAndFlush = async (messages, batches, extra = {}) => {
      const sending = rig.producer.send({ topic: TOPIC, messages, ...extra })
      sending.catch(() => {})
      await waitFor(() => debit.mock.calls.length === batches)
      return { sending, flushed: rig.producer.flush() }
    }

    /** @returns {Promise<string[]>} the record values written to partition 0, in write order */
    const writtenToP0 = async () => {
      const values = []
      for (const { partition, batch } of rig.produced().flatMap(({ partitions }) => partitions)) {
        if (partition !== 0) continue
        const { records } = await RecordBatchDecoder(new Decoder(batch))
        values.push(...records.map(({ value }) => String(value)))
      }
      return values
    }

    test('on the plain path a later send queues behind an earlier unwritten batch of its partition held in the same write queue', async () => {
      jest.useFakeTimers({ doNotFake: ['nextTick', 'setImmediate', 'queueMicrotask'] })
      const produce = jest.spyOn(Broker.prototype, 'produce')
      rig = await Rig.start({ idempotent: false, maxInFlightRequests: 1, linger: 60000 })
      let queueSize = 0
      rig.producer.on(rig.producer.events.REQUEST_QUEUE_SIZE, ({ payload }) => {
        queueSize = payload.queueSize
      })
      const hold = rig.cluster.holdReply({ api: 'Produce' })

      const a = await sendAndFlush([{ value: 'a', partition: 0 }], 1)
      expect(await hold.executed()).not.toBeNull()
      const b = await sendAndFlush([{ value: 'b', partition: 0 }], 2)
      await waitFor(() => queueSize === 1)
      const c = await sendAndFlush(
        [
          { value: 'c', partition: 0 },
          { value: 'c-sibling', partition: 1 },
        ],
        4
      )
      await waitFor(() => produce.mock.calls.length === 3)

      // The batch for partition 0 goes with its sibling, queued behind b, not after b's answer.
      expect([...partitionsOf(produce.mock.calls[2])].sort()).toEqual([0, 1])
      await waitFor(() => queueSize === 2)
      expect(produceRequests()).toHaveLength(1)

      hold.deliver()
      await expect(
        Promise.all([a, b, c].flatMap(({ sending, flushed }) => [sending, flushed]))
      ).resolves.toBeDefined()
      expect(produce).toHaveBeenCalledTimes(3)
      expect(produceRequests()).toHaveLength(3)
      expect(await writtenToP0()).toEqual(['a', 'b', 'c'])
      await expectReleased()
    })

    test('on the plain path a later send follows an earlier batch of its partition still being encoded, in one request with its sibling', async () => {
      jest.useFakeTimers({ doNotFake: ['nextTick', 'setImmediate', 'queueMicrotask'] })
      const held = holdCodec()
      const produce = jest.spyOn(Broker.prototype, 'produce')
      rig = await Rig.start({ idempotent: false, linger: 60000 })

      const a = await sendAndFlush([{ value: 'a', partition: 0 }], 1, compressed)
      await waitFor(() => held.compress.mock.calls.length === 1)
      const c = await sendAndFlush(
        [
          { value: 'c', partition: 0 },
          { value: 'c-sibling', partition: 1 },
        ],
        3
      )

      // c is encoded first, but its request keeps its place behind a's on the connection.
      await waitFor(() => produce.mock.calls.length === 2)
      expect([...partitionsOf(produce.mock.calls[1])].sort()).toEqual([0, 1])
      for (let i = 0; i < 10; i += 1) await tick()
      expect(produceRequests()).toHaveLength(0)

      held.release()
      await expect(
        Promise.all([a, c].flatMap(({ sending, flushed }) => [sending, flushed]))
      ).resolves.toBeDefined()
      expect(produce).toHaveBeenCalledTimes(2)
      expect(await writtenToP0()).toEqual(['a', 'c'])
      await expectReleased()
    })

    test('on the plain path a held batch goes as soon as its predecessor takes its place, while its sibling request is unanswered', async () => {
      jest.useFakeTimers({ doNotFake: ['nextTick', 'setImmediate', 'queueMicrotask'] })
      const parked = parkProduceOf('a-parked')
      const produce = Broker.prototype.produce
      rig = await Rig.start({ idempotent: false, linger: 60000 })

      const a = await sendAndFlush([{ value: 'a-parked', partition: 0 }], 1)
      await waitFor(parked.entered)
      const hold = rig.cluster.holdReply({ api: 'Produce' })
      const c = await sendAndFlush(
        [
          { value: 'c', partition: 0 },
          { value: 'c-sibling', partition: 1 },
        ],
        3
      )
      await waitFor(() => produce.mock.calls.length === 2)
      expect(partitionsOf(produce.mock.calls[1])).toEqual([1])
      expect(await hold.executed()).not.toBeNull()

      // c's partition 0 batch follows a within its round, before the sibling's answer.
      parked.release()
      await waitFor(() => produce.mock.calls.length === 3)
      expect(partitionsOf(produce.mock.calls[2])).toEqual([0])

      hold.deliver()
      await expect(
        Promise.all([a, c].flatMap(({ sending, flushed }) => [sending, flushed]))
      ).resolves.toBeDefined()
      expect(produce).toHaveBeenCalledTimes(3)
      expect(await writtenToP0()).toEqual(['a-parked', 'c'])
      await expectReleased()
    })

    test('on the plain path a forced close while a batch is held keeps its call charged until its written request ends', async () => {
      jest.useFakeTimers({ doNotFake: ['nextTick', 'setImmediate', 'queueMicrotask'] })
      const parked = parkProduceOf('a-parked')
      const produce = Broker.prototype.produce
      rig = await Rig.start({ idempotent: false, linger: 60000 })
      const repay = jest.spyOn(Admission.prototype, 'repay')
      let openCluster
      const clusterOpen = new Promise((resolve) => {
        openCluster = resolve
      })
      const disconnect = Cluster.prototype.disconnect
      jest.spyOn(Cluster.prototype, 'disconnect').mockImplementation(async function (...args) {
        await clusterOpen
        return disconnect.apply(this, args)
      })

      const a = await sendAndFlush([{ value: 'a-parked', partition: 0 }], 1)
      await waitFor(parked.entered)
      const hold = rig.cluster.holdReply({ api: 'Produce' })
      const c = await sendAndFlush(
        [
          { value: 'c', partition: 0 },
          { value: 'c-sibling', partition: 1 },
        ],
        3
      )
      await waitFor(() => produce.mock.calls.length === 2)
      expect(await hold.executed()).not.toBeNull()

      // c's partition 0 batch is held in the round while its sibling's request is unanswered.
      const closed = rig.producer.disconnect({ timeout: 0 })
      await expect(c.sending).rejects.toThrow(KafkaJSProducerClosedError)
      for (let i = 0; i < 20; i += 1) await tick()
      expect(repay).not.toHaveBeenCalled()

      openCluster()
      parked.release()
      await closed
      await Promise.allSettled([a.sending, a.flushed, c.flushed])
      await waitFor(() => repay.mock.calls.length > 0)
      await expectReleased()
    })

    test('on the plain path a send queued behind a frame refused at its write is refused unwritten and goes out after it', async () => {
      jest.useFakeTimers({ doNotFake: ['nextTick', 'setImmediate', 'queueMicrotask'] })
      CompressionCodecs[CompressionTypes.GZIP] = () => ({
        ...gzip,
        async compress(encoder, ...rest) {
          const both =
            encoder.buffer.includes(Buffer.from('big-1')) &&
            encoder.buffer.includes(Buffer.from('big-2'))
          return both ? Buffer.alloc(5000) : gzip.compress(encoder, ...rest)
        },
      })
      const produce = jest.spyOn(Broker.prototype, 'produce')
      rig = await Rig.start({
        idempotent: false,
        maxInFlightRequests: 1,
        linger: 60000,
        maxRequestSize: 4096,
      })
      let queueSize = 0
      rig.producer.on(rig.producer.events.REQUEST_QUEUE_SIZE, ({ payload }) => {
        queueSize = payload.queueSize
      })
      const hold = rig.cluster.holdReply({ api: 'Produce' })

      const first = await sendAndFlush([{ value: 'first', partition: 1 }], 1)
      expect(await hold.executed()).not.toBeNull()
      const big = await sendAndFlush(
        [
          { value: 'big-1', partition: 0 },
          { value: 'big-2', partition: 0 },
        ],
        2,
        compressed
      )
      await waitFor(() => queueSize === 1)
      const after = await sendAndFlush([{ value: 'after', partition: 0 }], 3)
      await waitFor(() => queueSize === 2)
      expect(produce).toHaveBeenCalledTimes(3)

      // The too large frame is refused at its write, so the one queued behind it is refused too.
      hold.deliver()
      await expect(
        Promise.all([first, big, after].flatMap(({ sending, flushed }) => [sending, flushed]))
      ).resolves.toBeDefined()
      expect(await writtenToP0()).toEqual(['big-1', 'big-2', 'after'])
      expect(produce.mock.calls.map(partitionsOf)).toEqual([[1], [0], [0], [0], [0], [0]])
      expect(produceRequests()).toHaveLength(4)
      await expectReleased()
    })

    test('an implicit downgrade preserves partition order behind an unwritten idempotent batch', async () => {
      let releaseA
      let aEntered = false
      const aParked = new Promise((resolve) => {
        releaseA = resolve
      })
      CompressionCodecs[CompressionTypes.GZIP] = () => ({
        ...gzip,
        async compress(encoder, ...rest) {
          if (encoder.buffer.includes(Buffer.from('idempotent-a'))) {
            aEntered = true
            await aParked
          }
          return gzip.compress(encoder, ...rest)
        },
      })
      const originalWaitTurn = PartitionOrder.prototype.waitTurn
      let orderWaits = 0
      jest.spyOn(PartitionOrder.prototype, 'waitTurn').mockImplementation(function (entry) {
        orderWaits += 1
        return originalWaitTurn.call(this, entry)
      })
      rig = await Rig.start({ linger: 0 })
      const firstA = rig.producer.send({
        topic: TOPIC,
        messages: [{ value: 'idempotent-a', partition: 0 }],
        ...compressed,
      })
      try {
        await waitFor(() => aEntered)
        expect(rig.producer.isIdempotent()).toBe(true)
        expect(rig.produced()).toEqual([])

        const secondB = rig.producer.send({
          topic: TOPIC,
          messages: [{ value: 'downgraded-b', partition: 0 }],
          acks: 1,
        })
        await waitFor(() => orderWaits === 1)
        expect(rig.producer.isIdempotent()).toBe(false)
        expect(rig.produced()).toEqual([])

        releaseA()
        await expect(Promise.all([firstA, secondB])).resolves.toHaveLength(2)

        const p0Batches = rig
          .produced()
          .flatMap(({ partitions }) => partitions)
          .filter(({ partition }) => partition === 0)
        expect(p0Batches).toHaveLength(2)
        expect(p0Batches[0].producerId >= 0n).toBe(true)
        expect(p0Batches[0].sequence).toBe(0)
        expect(p0Batches[1].producerId).toBe(-1n)
        const decoded = []
        for (const { batch } of p0Batches) {
          const { records } = await RecordBatchDecoder(new Decoder(batch))
          decoded.push(...records.map(({ value }) => String(value)))
        }
        expect(decoded).toEqual(['idempotent-a', 'downgraded-b'])
        await expectReleased()
      } finally {
        releaseA()
      }
    })

    test('expiring a parked idempotent head releases a downgraded plain send on the same partition', async () => {
      jest.useFakeTimers({ doNotFake: ['nextTick', 'setImmediate', 'queueMicrotask'] })
      const held = holdCodec()
      const originalWaitTurn = PartitionOrder.prototype.waitTurn
      let orderWaits = 0
      jest.spyOn(PartitionOrder.prototype, 'waitTurn').mockImplementation(function (entry) {
        orderWaits += 1
        return originalWaitTurn.call(this, entry)
      })
      rig = await Rig.start({ deliveryTimeout: 5000, linger: 0 })
      const connected = jest.getTimerCount()
      const expiredA = rig.producer
        .send({
          topic: TOPIC,
          messages: [{ value: 'expired-a', partition: 0 }],
          ...compressed,
        })
        .catch((error) => error)
      try {
        await waitFor(() => held.compress.mock.calls.length === 1)
        await jest.advanceTimersByTimeAsync(1000)
        const downgradedB = rig.producer.send({
          topic: TOPIC,
          messages: [{ value: 'downgraded-b', partition: 0 }],
          acks: 1,
        })
        await waitFor(() => orderWaits === 1)
        expect(rig.producer.isIdempotent()).toBe(false)
        expect(rig.produced()).toEqual([])

        await jest.advanceTimersByTimeAsync(4000)
        expect(await expiredA).toMatchObject({ name: 'KafkaJSDeliveryTimeout', outcome: 'unsent' })
        await expect(downgradedB).resolves.toEqual([expect.objectContaining({ partition: 0 })])

        const p0Batches = rig
          .produced()
          .flatMap(({ partitions }) => partitions)
          .filter(({ partition }) => partition === 0)
        expect(p0Batches).toHaveLength(1)
        expect(p0Batches[0].producerId).toBe(-1n)
        const { records } = await RecordBatchDecoder(new Decoder(p0Batches[0].batch))
        expect(records.map(({ value }) => String(value))).toEqual(['downgraded-b'])

        held.release()
        await held.finished
        await tick()
        expect(rig.produced()).toHaveLength(1)
        await expectReleased()
        expect(jest.getTimerCount()).toBe(connected)
      } finally {
        held.release()
      }
    })

    test.each(PATHS)(
      'on %s keeps a nontransactional codec error with a throwing outcome getter opaque and delivers a sibling',
      async (_, options) => {
        let getterCalls = 0
        const thrown = new Error('nontransactional codec failed')
        for (const prop of ['outcome', 'message', 'constructor']) {
          Object.defineProperty(thrown, prop, {
            get() {
              getterCalls += 1
              throw new Error(`${prop} getter threw`)
            },
          })
        }
        CompressionCodecs[CompressionTypes.GZIP] = () => ({
          ...gzip,
          async compress(encoder, ...rest) {
            if (encoder.buffer.includes(Buffer.from('bad-outcome'))) {
              throw thrown
            }
            return gzip.compress(encoder, ...rest)
          },
        })
        rig = await Rig.start({ linger: 60000, ...options })

        const bad = rig.producer
          .send({
            topic: TOPIC,
            messages: [
              { value: 'bad-outcome', partition: 0 },
              { value: 'good-part', partition: 1 },
            ],
            ...compressed,
          })
          .catch((failure) => failure)
        const sibling = rig.producer.send({
          topic: TOPIC,
          messages: [{ value: 'sibling-send', partition: 1 }],
          ...compressed,
        })
        await waitFor(() => acquire.mock.calls.length === 2 && debit.mock.calls.length === 2)
        await tick()

        await expect(rig.producer.flush()).resolves.toBeUndefined()
        expect(await bad).toBe(thrown)
        await expect(sibling).resolves.toEqual([expect.objectContaining({ partition: 1 })])
        expect(getterCalls).toBe(0)
        await expectReleased()

        const next = rig.producer.send({
          topic: TOPIC,
          messages: [{ value: 'after-failure', partition: 0 }],
          ...compressed,
        })
        await expect(rig.producer.flush()).resolves.toBeUndefined()
        await expect(next).resolves.toEqual([expect.objectContaining({ partition: 0 })])
        await expectReleased()
        expect(getterCalls).toBe(0)
      }
    )

    /** Yields transport turns and advances fake time in small steps until `predicate` holds. */
    const waitForWithTimers = async (predicate, { step = 10, maxAdvance = 400 } = {}) => {
      for (let elapsed = 0; elapsed < maxAdvance && !predicate(); elapsed += step) {
        await tick()
        if (predicate()) break
        await jest.advanceTimersByTimeAsync(step)
      }
      await waitFor(predicate)
    }

    const startTwoNodeMixedRetry = async (options, onP1Retry) => {
      let releaseP0
      let p0Entered = false
      const p0Parked = new Promise((resolve) => {
        releaseP0 = resolve
      })
      let p1Calls = 0
      let releaseP1Retry
      const p1RetryParked = new Promise((resolve) => {
        releaseP1Retry = resolve
      })
      CompressionCodecs[CompressionTypes.GZIP] = () => ({
        ...gzip,
        async compress(encoder, ...rest) {
          if (encoder.buffer.includes(Buffer.from('p0-held'))) {
            p0Entered = true
            await p0Parked
          }
          if (encoder.buffer.includes(Buffer.from('p1-retry'))) {
            p1Calls += 1
            if (p1Calls === 2) {
              await p1RetryParked
              onP1Retry()
            }
          }
          return gzip.compress(encoder, ...rest)
        },
      })
      const nodes = [
        { id: 0, host: 'node0', port: 9092 },
        { id: 1, host: 'node1', port: 9093 },
      ]
      const cluster = producerScript(createScriptedCluster({ nodes }), {
        topic: TOPIC,
        partitions: 2,
      })
      cluster.answer('Metadata', () => ({
        brokers: nodes.map(({ id, host, port }) => ({
          nodeId: id,
          host,
          port,
          rack: null,
        })),
        controllerId: 0,
        topics: [
          {
            errorCode: 0,
            name: TOPIC,
            topicId: TOPIC_ID,
            isInternal: false,
            topicAuthorizedOperations: -2147483648,
            partitions: [
              {
                errorCode: 0,
                partitionIndex: 0,
                leaderId: 0,
                leaderEpoch: 5,
                replicas: [0, 1],
                isr: [0, 1],
                offlineReplicas: [],
              },
              {
                errorCode: 0,
                partitionIndex: 1,
                leaderId: 1,
                leaderEpoch: 5,
                replicas: [0, 1],
                isr: [0, 1],
                offlineReplicas: [],
              },
            ],
          },
        ],
      }))
      const clusterConnect = jest.spyOn(Cluster.prototype, 'connect')
      const producer = new Kafka({ ...cluster.kafkaOptions(), requestTimeout: 1000 }).producer({
        deliveryTimeout: 5000,
        linger: 2000,
        retry: RETRY,
        ...options,
      })
      await producer.connect()
      rig = new Rig(cluster, producer)
      const [clientCluster] = clusterConnect.mock.contexts
      expect(clientCluster).toBeDefined()
      // Route post-bootstrap metadata refreshes through the unblocked node 1 while node 0's
      // connection queue is parked behind p0's codec call.
      const originalFindConnectedBroker = clientCluster.brokerPool.findConnectedBroker.bind(
        clientCluster.brokerPool
      )
      jest
        .spyOn(clientCluster.brokerPool, 'findConnectedBroker')
        .mockImplementation((args) =>
          clientCluster.brokerPool.hasNode('1')
            ? clientCluster.brokerPool.findBroker({ nodeId: '1', ...args })
            : originalFindConnectedBroker(args)
        )
      let produceAnswers = 0
      answerProduce(() => {
        produceAnswers += 1
        return 7
      })
      return {
        isP0Entered: () => p0Entered,
        p1Calls: () => p1Calls,
        produceAnswers: () => produceAnswers,
        releaseP0,
        releaseP1Retry,
      }
    }

    test.each(PATHS)(
      'on %s reports outcome unknown when an unwritten share expires before a previously written share fails codec on retry',
      async (_, options) => {
        jest.useFakeTimers({ doNotFake: ['nextTick', 'setImmediate', 'queueMicrotask'] })
        let getterCalls = 0
        const thrown = new Error('retry codec failed')
        for (const prop of ['outcome', 'message', 'constructor']) {
          Object.defineProperty(thrown, prop, {
            get() {
              getterCalls += 1
              throw new Error(`${prop} getter threw`)
            },
          })
        }
        const state = await startTwoNodeMixedRetry(options, () => {
          throw thrown
        })

        try {
          const older = rig.producer
            .send({
              topic: TOPIC,
              messages: [{ value: 'p0-held', partition: 0 }],
              ...compressed,
            })
            .catch((failure) => failure)
          await waitFor(() => debit.mock.calls.length === 1)
          await jest.advanceTimersByTimeAsync(1000)

          const mixed = rig.producer
            .send({
              topic: TOPIC,
              messages: [
                { value: 'p0-joined', partition: 0 },
                { value: 'p1-retry', partition: 1 },
              ],
              ...compressed,
            })
            .catch((failure) => failure)
          await waitFor(() => debit.mock.calls.length === 2)

          // Let p0's linger fire alone so p0 and p1 enter separate sendPartitioned calls and p1
          // can retry independently on the plain path while p0 stays parked in compress.
          await jest.advanceTimersByTimeAsync(1000)
          await waitFor(() => state.isP0Entered())

          const flushed = rig.producer.flush()
          flushed.catch(() => {})
          await waitFor(() => state.produceAnswers() === 1)
          await waitForWithTimers(() => state.p1Calls() === 2)

          await jest.advanceTimersByTimeAsync(3000)
          expect(await older).toMatchObject({
            name: 'KafkaJSDeliveryTimeout',
            outcome: 'unsent',
          })

          state.releaseP1Retry()
          const error = await mixed
          expect(error).toBeInstanceOf(KafkaJSDeliveryTimeout)
          expect(error.outcome).toBe('unknown')
          expect(error.cause).toMatchObject({
            name: 'KafkaJSDeliveryTimeout',
            outcome: 'unsent',
          })
          expect(getterCalls).toBe(0)
          await expect(flushed).resolves.toBeUndefined()
          state.releaseP0()
          await expectReleased()
        } finally {
          state.releaseP1Retry()
          state.releaseP0()
        }
      }
    )

    test.each(PATHS)(
      'on %s preserves exact codec error identity when a previously written share fails codec on retry before an unwritten share settles',
      async (_, options) => {
        jest.useFakeTimers({ doNotFake: ['nextTick', 'setImmediate', 'queueMicrotask'] })
        let getterCalls = 0
        const thrown = new Error('retry codec failed first')
        for (const prop of ['outcome', 'message', 'constructor']) {
          Object.defineProperty(thrown, prop, {
            get() {
              getterCalls += 1
              throw new Error(`${prop} getter threw`)
            },
          })
        }
        const state = await startTwoNodeMixedRetry(options, () => {
          throw thrown
        })

        try {
          const older = rig.producer
            .send({
              topic: TOPIC,
              messages: [{ value: 'p0-held', partition: 0 }],
              ...compressed,
            })
            .catch((failure) => failure)
          await waitFor(() => debit.mock.calls.length === 1)
          await jest.advanceTimersByTimeAsync(1000)

          const mixed = rig.producer
            .send({
              topic: TOPIC,
              messages: [
                { value: 'p0-joined', partition: 0 },
                { value: 'p1-retry', partition: 1 },
              ],
              ...compressed,
            })
            .catch((failure) => failure)
          await waitFor(() => debit.mock.calls.length === 2)

          // Let p0's linger fire alone so p0 and p1 enter separate sendPartitioned calls and p1
          // can retry independently on the plain path while p0 stays parked in compress.
          await jest.advanceTimersByTimeAsync(1000)
          await waitFor(() => state.isP0Entered())

          const flushed = rig.producer.flush()
          flushed.catch(() => {})
          await waitFor(() => state.produceAnswers() === 1)
          await waitForWithTimers(() => state.p1Calls() === 2)

          state.releaseP1Retry()
          for (let i = 0; i < 10; i += 1) await tick()

          await jest.advanceTimersByTimeAsync(3000)
          expect(await older).toMatchObject({
            name: 'KafkaJSDeliveryTimeout',
            outcome: 'unsent',
          })
          expect(await mixed).toBe(thrown)
          expect(getterCalls).toBe(0)
          await expect(flushed).resolves.toBeUndefined()
          state.releaseP0()
          await expectReleased()
        } finally {
          state.releaseP1Retry()
          state.releaseP0()
        }
      }
    )

    test('does not invoke a thrown Proxy prototype trap at the codec boundary', async () => {
      let protoTraps = 0
      const proxied = new Proxy(new Error('proxied codec error'), {
        getPrototypeOf(target) {
          protoTraps += 1
          return Reflect.getPrototypeOf(target)
        },
      })
      const callbacks = new DeliveryCallbacks()
      const guarded = callbacks.codec(
        () => ({
          compress: async () => {
            throw proxied
          },
        }),
        CompressionCodecs
      )

      const error = await guarded.compress().catch((failure) => failure)
      expect(protoTraps).toBe(0)
      expect(error).toBeInstanceOf(Error)
      expect(error.cause).toBe(proxied)
    })

    test('PartitionOrder releases heads in order and wakes only the next entry', async () => {
      const order = new PartitionOrder()
      const make = (partition) => ({ batch: { topic: TOPIC, partition } })
      const first = order.enqueue(make(0))
      const second = order.enqueue(make(0))
      const third = order.enqueue(make(0))
      const other = order.enqueue(make(1))

      expect(order.isHead(first)).toBe(true)
      expect(order.isHead(second)).toBe(false)
      expect(order.isHead(third)).toBe(false)
      expect(order.isHead(other)).toBe(true)
      expect(order.hasBlocker([{ order: first }, { order: other }])).toBe(false)
      expect(order.hasBlocker([{ order: second }])).toBe(true)

      let secondWoke = false
      let thirdWoke = false
      order.waitTurn(second).then(() => {
        secondWoke = true
      })
      order.waitTurn(third).then(() => {
        thirdWoke = true
      })

      order.release(first)
      await tick()
      expect(order.isHead(second)).toBe(true)
      expect(order.isHead(third)).toBe(false)
      expect(secondWoke).toBe(true)
      expect(thirdWoke).toBe(false)

      order.release(second)
      await tick()
      expect(order.isHead(third)).toBe(true)
      expect(thirdWoke).toBe(true)

      order.release(third)
      order.release(other)
      expect(order.isHead(third)).toBe(true)
    })

    test('PartitionOrder unlinks a middle expired entry without waking the tail', async () => {
      const order = new PartitionOrder()
      const make = () => ({ batch: { topic: TOPIC, partition: 0 } })
      const first = order.enqueue(make())
      const middle = order.enqueue(make())
      const tail = order.enqueue(make())

      let middleWoke = false
      let tailWoke = false
      order.waitTurn(middle).then(() => {
        middleWoke = true
      })
      order.waitTurn(tail).then(() => {
        tailWoke = true
      })

      order.release(middle)
      await tick()
      expect(middleWoke).toBe(true)
      expect(tailWoke).toBe(false)
      expect(order.isHead(first)).toBe(true)
      expect(order.isHead(tail)).toBe(false)

      order.release(first)
      await tick()
      expect(order.isHead(tail)).toBe(true)
      expect(tailWoke).toBe(true)
      order.release(tail)
    })

    test('PartitionOrder inserts a split head ahead of its tail in constant time', async () => {
      const order = new PartitionOrder()
      const make = () => ({ batch: { topic: TOPIC, partition: 0 } })
      const tail = order.enqueue(make())
      const waiting = order.enqueue(make())
      const head = order.insertBefore(make(), tail)

      expect(order.isHead(head)).toBe(true)
      expect(order.isHead(tail)).toBe(false)
      expect(order.isHead(waiting)).toBe(false)
      expect(order.hasBlocker([{ order: head }])).toBe(false)
      expect(order.hasBlocker([{ order: tail }])).toBe(true)

      let waitingWoke = false
      order.waitTurn(waiting).then(() => {
        waitingWoke = true
      })

      order.release(head)
      await tick()
      expect(order.isHead(tail)).toBe(true)
      expect(order.isHead(waiting)).toBe(false)
      expect(waitingWoke).toBe(false)

      order.release(tail)
      await tick()
      expect(order.isHead(waiting)).toBe(true)
      expect(waitingWoke).toBe(true)
      order.release(waiting)
    })

    test('a split idempotent head delivers both children in contiguous sequence ahead of a waiting downgraded plain send', async () => {
      let releaseParent
      let parentEntered = false
      const parentParked = new Promise((resolve) => {
        releaseParent = resolve
      })
      CompressionCodecs[CompressionTypes.GZIP] = () => ({
        ...gzip,
        async compress(encoder, ...rest) {
          const hasFirst = encoder.buffer.includes(Buffer.from('split-child-1'))
          const hasSecond = encoder.buffer.includes(Buffer.from('split-child-2'))
          if (hasFirst && hasSecond) {
            parentEntered = true
            await parentParked
            return Buffer.alloc(5000)
          }
          return gzip.compress(encoder, ...rest)
        },
      })
      const originalWaitTurn = PartitionOrder.prototype.waitTurn
      let orderWaits = 0
      jest.spyOn(PartitionOrder.prototype, 'waitTurn').mockImplementation(function (entry) {
        orderWaits += 1
        return originalWaitTurn.call(this, entry)
      })
      rig = await Rig.start({ linger: 0, maxRequestSize: 4096 })

      try {
        const parentSend = rig.producer.send({
          topic: TOPIC,
          messages: [
            { value: 'split-child-1', partition: 0 },
            { value: 'split-child-2', partition: 0 },
          ],
          ...compressed,
        })
        parentSend.catch(() => {})
        await waitFor(() => parentEntered)
        expect(rig.producer.isIdempotent()).toBe(true)
        expect(rig.produced()).toEqual([])

        const downgraded = rig.producer.send({
          topic: TOPIC,
          messages: [{ value: 'downgraded-after-split', partition: 0 }],
          acks: 1,
        })
        downgraded.catch(() => {})
        await waitFor(() => orderWaits === 1)
        expect(rig.producer.isIdempotent()).toBe(false)
        expect(rig.produced()).toEqual([])

        releaseParent()
        await expect(Promise.all([parentSend, downgraded])).resolves.toHaveLength(2)

        const p0Batches = rig
          .produced()
          .flatMap(({ partitions }) => partitions)
          .filter(({ partition }) => partition === 0)
        expect(p0Batches).toHaveLength(3)
        expect(p0Batches[0].producerId >= 0n).toBe(true)
        expect(p0Batches[1].producerId).toBe(p0Batches[0].producerId)
        expect(p0Batches[0].sequence).toBe(0)
        expect(p0Batches[1].sequence).toBe(1)
        expect(p0Batches[2].producerId).toBe(-1n)
        const decoded = []
        for (const { batch } of p0Batches) {
          const { records } = await RecordBatchDecoder(new Decoder(batch))
          decoded.push(...records.map(({ value }) => String(value)))
        }
        expect(decoded).toEqual(['split-child-1', 'split-child-2', 'downgraded-after-split'])
        await expectReleased()
      } finally {
        releaseParent()
      }
    })

    test('a terminal failure of a split idempotent child releases a waiting downgraded plain send', async () => {
      let releaseParent
      let parentEntered = false
      const parentParked = new Promise((resolve) => {
        releaseParent = resolve
      })
      CompressionCodecs[CompressionTypes.GZIP] = () => ({
        ...gzip,
        async compress(encoder, ...rest) {
          const hasFirst = encoder.buffer.includes(Buffer.from('split-child-1'))
          const hasSecond = encoder.buffer.includes(Buffer.from('split-child-2'))
          if (hasFirst && hasSecond) {
            parentEntered = true
            await parentParked
            return Buffer.alloc(5000)
          }
          if (hasSecond) {
            return Buffer.alloc(5000)
          }
          return gzip.compress(encoder, ...rest)
        },
      })
      const originalWaitTurn = PartitionOrder.prototype.waitTurn
      let orderWaits = 0
      jest.spyOn(PartitionOrder.prototype, 'waitTurn').mockImplementation(function (entry) {
        orderWaits += 1
        return originalWaitTurn.call(this, entry)
      })
      rig = await Rig.start({ linger: 0, maxRequestSize: 4096 })

      try {
        const parentSend = rig.producer
          .send({
            topic: TOPIC,
            messages: [
              { value: 'split-child-1', partition: 0 },
              { value: 'split-child-2', partition: 0 },
            ],
            ...compressed,
          })
          .catch((error) => error)
        await waitFor(() => parentEntered)
        expect(rig.producer.isIdempotent()).toBe(true)
        expect(rig.produced()).toEqual([])

        const downgraded = rig.producer.send({
          topic: TOPIC,
          messages: [{ value: 'downgraded-after-child-failure', partition: 0 }],
          acks: 1,
        })
        downgraded.catch(() => {})
        await waitFor(() => orderWaits === 1)
        expect(rig.producer.isIdempotent()).toBe(false)
        expect(rig.produced()).toEqual([])

        releaseParent()
        expect(await parentSend).toBeInstanceOf(KafkaJSRecordTooLargeError)
        await expect(downgraded).resolves.toEqual([expect.objectContaining({ partition: 0 })])

        const p0Batches = rig
          .produced()
          .flatMap(({ partitions }) => partitions)
          .filter(({ partition }) => partition === 0)
        expect(p0Batches).toHaveLength(2)
        expect(p0Batches[0].producerId >= 0n).toBe(true)
        expect(p0Batches[0].sequence).toBe(0)
        expect(p0Batches[1].producerId).toBe(-1n)
        const decoded = []
        for (const { batch } of p0Batches) {
          const { records } = await RecordBatchDecoder(new Decoder(batch))
          decoded.push(...records.map(({ value }) => String(value)))
        }
        expect(decoded).toEqual(['split-child-1', 'downgraded-after-child-failure'])
        await expectReleased()
      } finally {
        releaseParent()
      }
    })

    test('a plain send waits for a blocked partition after a sibling settles terminally during broker lookup', async () => {
      // The predecessor's request waits before its connection: it holds no place in a write
      // order, so the successor is blocked behind it.
      const p0Park = parkProduceOf('p0-predecessor')
      const releaseP0 = p0Park.release
      const nodes = [
        { id: 0, host: 'node0', port: 9092 },
        { id: 1, host: 'node1', port: 9093 },
      ]
      const cluster = producerScript(createScriptedCluster({ nodes }), {
        topic: TOPIC,
        partitions: 2,
      })
      cluster.answer('Metadata', () => ({
        brokers: nodes.map(({ id, host, port }) => ({
          nodeId: id,
          host,
          port,
          rack: null,
        })),
        controllerId: 0,
        topics: [
          {
            errorCode: 0,
            name: TOPIC,
            topicId: TOPIC_ID,
            isInternal: false,
            topicAuthorizedOperations: -2147483648,
            partitions: [
              {
                errorCode: 0,
                partitionIndex: 0,
                leaderId: 0,
                leaderEpoch: 5,
                replicas: [0, 1],
                isr: [0, 1],
                offlineReplicas: [],
              },
              {
                errorCode: 0,
                partitionIndex: 1,
                leaderId: 1,
                leaderEpoch: 5,
                replicas: [0, 1],
                isr: [0, 1],
                offlineReplicas: [],
              },
            ],
          },
        ],
      }))
      const clusterConnect = jest.spyOn(Cluster.prototype, 'connect')
      const producer = new Kafka({ ...cluster.kafkaOptions(), requestTimeout: 1000 }).producer({
        idempotent: false,
        linger: 0,
        retry: { retries: 0, initialRetryTime: 10, maxRetryTime: 10, factor: 0 },
      })
      await producer.connect()
      rig = new Rig(cluster, producer)
      const [clientCluster] = clusterConnect.mock.contexts
      expect(clientCluster).toBeDefined()

      const lookupFailure = new KafkaJSNonRetriableError('SASL authentication failed on node 1')
      let node1Lookups = 0
      const originalFindBroker = clientCluster.findBroker.bind(clientCluster)
      jest.spyOn(clientCluster, 'findBroker').mockImplementation((args) => {
        if (String(args?.nodeId) === '1') {
          node1Lookups += 1
          return Promise.reject(lookupFailure)
        }
        return originalFindBroker(args)
      })
      const originalWaitTurn = PartitionOrder.prototype.waitTurn
      let orderWaits = 0
      jest.spyOn(PartitionOrder.prototype, 'waitTurn').mockImplementation(function (entry) {
        orderWaits += 1
        return originalWaitTurn.call(this, entry)
      })

      try {
        const older = rig.producer.send({
          topic: TOPIC,
          messages: [{ value: 'p0-predecessor', partition: 0 }],
        })
        older.catch(() => {})
        await waitFor(p0Park.entered)
        expect(rig.produced()).toEqual([])

        let groupedSettled = false
        const grouped = rig.producer
          .send({
            topic: TOPIC,
            messages: [
              { value: 'p0-successor', partition: 0 },
              { value: 'p1-failed-lookup', partition: 1 },
            ],
          })
          .then(
            () => {
              groupedSettled = true
              return null
            },
            (error) => {
              groupedSettled = true
              return error
            }
          )
        await waitFor(() => node1Lookups === 1 && orderWaits === 1)
        await tick()
        expect(groupedSettled).toBe(false)
        expect(rig.produced()).toEqual([])

        releaseP0()
        await expect(older).resolves.toEqual([expect.objectContaining({ partition: 0 })])
        expect(await grouped).toBe(lookupFailure)

        const allBatches = rig.produced().flatMap(({ partitions }) => partitions)
        const p0Batches = allBatches.filter(({ partition }) => partition === 0)
        expect(allBatches.filter(({ partition }) => partition === 1)).toHaveLength(0)
        expect(p0Batches).toHaveLength(2)
        const decoded = []
        for (const { batch } of p0Batches) {
          const { records } = await RecordBatchDecoder(new Decoder(batch))
          decoded.push(...records.map(({ value }) => String(value)))
        }
        expect(decoded).toEqual(['p0-predecessor', 'p0-successor'])
        expect(node1Lookups).toBe(1)
        await expectReleased()
      } finally {
        releaseP0()
      }
    })

    test('a plain send waits for a blocked partition after an expired sibling leaves a retryable lookup failure', async () => {
      jest.useFakeTimers({ doNotFake: ['nextTick', 'setImmediate', 'queueMicrotask'] })
      const p0PredecessorValue = `p0-predecessor-${'x'.repeat(64)}`
      // The predecessor's request waits before its connection: it holds no place in a write
      // order, so the successor is blocked behind it.
      const p0Park = parkProduceOf('p0-predecessor')
      const releaseP0 = p0Park.release
      const nodes = [
        { id: 0, host: 'node0', port: 9092 },
        { id: 1, host: 'node1', port: 9093 },
        { id: 2, host: 'node2', port: 9094 },
      ]
      const cluster = producerScript(createScriptedCluster({ nodes }), {
        topic: TOPIC,
        partitions: 3,
      })
      cluster.answer('Metadata', () => ({
        brokers: nodes.map(({ id, host, port }) => ({
          nodeId: id,
          host,
          port,
          rack: null,
        })),
        controllerId: 0,
        topics: [
          {
            errorCode: 0,
            name: TOPIC,
            topicId: TOPIC_ID,
            isInternal: false,
            topicAuthorizedOperations: -2147483648,
            partitions: [
              {
                errorCode: 0,
                partitionIndex: 0,
                leaderId: 0,
                leaderEpoch: 5,
                replicas: [0, 1, 2],
                isr: [0, 1, 2],
                offlineReplicas: [],
              },
              {
                errorCode: 0,
                partitionIndex: 1,
                leaderId: 1,
                leaderEpoch: 5,
                replicas: [0, 1, 2],
                isr: [0, 1, 2],
                offlineReplicas: [],
              },
              {
                errorCode: 0,
                partitionIndex: 2,
                leaderId: 2,
                leaderEpoch: 5,
                replicas: [0, 1, 2],
                isr: [0, 1, 2],
                offlineReplicas: [],
              },
            ],
          },
        ],
      }))
      const clusterConnect = jest.spyOn(Cluster.prototype, 'connect')
      const producer = new Kafka({ ...cluster.kafkaOptions(), requestTimeout: 1000 }).producer({
        idempotent: false,
        batchSize: 64,
        deliveryTimeout: 5000,
        linger: 2000,
        retry: { retries: 0, initialRetryTime: 10, maxRetryTime: 10, factor: 0 },
      })
      await producer.connect()
      rig = new Rig(cluster, producer)
      const [clientCluster] = clusterConnect.mock.contexts
      expect(clientCluster).toBeDefined()

      const retryableLookupFailure = new KafkaJSBrokerNotFound('Node 1 unavailable')
      const terminalLookupFailure = new KafkaJSNonRetriableError(
        'SASL authentication failed on node 2'
      )
      let rejectP2Lookup
      const p2LookupParked = new Promise((_, reject) => {
        rejectP2Lookup = reject
      })
      p2LookupParked.catch(() => {})
      let node1Lookups = 0
      let node2Lookups = 0
      const originalFindBroker = clientCluster.findBroker.bind(clientCluster)
      jest.spyOn(clientCluster, 'findBroker').mockImplementation((args) => {
        if (String(args?.nodeId) === '1') {
          node1Lookups += 1
          return Promise.reject(retryableLookupFailure)
        }
        if (String(args?.nodeId) === '2') {
          node2Lookups += 1
          return p2LookupParked
        }
        return originalFindBroker(args)
      })
      const originalWaitTurn = PartitionOrder.prototype.waitTurn
      let orderWaits = 0
      jest.spyOn(PartitionOrder.prototype, 'waitTurn').mockImplementation(function (entry) {
        orderWaits += 1
        return originalWaitTurn.call(this, entry)
      })

      try {
        const p1 = rig.producer
          .send({
            topic: TOPIC,
            messages: [{ value: 'p1-retryable-lookup', partition: 1 }],
          })
          .catch((failure) => failure)
        await waitFor(() => debit.mock.calls.length === 1)
        await jest.advanceTimersByTimeAsync(1000)

        const p0Predecessor = rig.producer.send({
          topic: TOPIC,
          messages: [{ value: p0PredecessorValue, partition: 0 }],
        })
        p0Predecessor.catch(() => {})
        await waitFor(p0Park.entered)
        expect(rig.produced()).toEqual([])
        await jest.advanceTimersByTimeAsync(500)

        let p0SuccessorSettled = false
        const p0Successor = rig.producer.send({
          topic: TOPIC,
          messages: [{ value: 'p0-successor', partition: 0 }],
        })
        p0Successor.then(
          () => {
            p0SuccessorSettled = true
          },
          () => {
            p0SuccessorSettled = true
          }
        )
        const p2 = rig.producer
          .send({
            topic: TOPIC,
            messages: [{ value: 'p2-terminal-lookup', partition: 2 }],
          })
          .catch((failure) => failure)
        await waitFor(() => debit.mock.calls.length === 4)

        const flushed = rig.producer.flush()
        flushed.catch(() => {})
        await waitFor(() => node1Lookups === 1 && node2Lookups === 1)

        await jest.advanceTimersByTimeAsync(3500)
        expect(await p1).toMatchObject({
          name: 'KafkaJSDeliveryTimeout',
          outcome: 'unsent',
        })
        expect(p0SuccessorSettled).toBe(false)

        rejectP2Lookup(terminalLookupFailure)
        await waitFor(() => orderWaits === 1)
        await tick()
        expect(await p2).toBe(terminalLookupFailure)
        expect(p0SuccessorSettled).toBe(false)
        expect(rig.produced()).toEqual([])

        releaseP0()
        await expect(p0Predecessor).resolves.toEqual([expect.objectContaining({ partition: 0 })])
        await expect(p0Successor).resolves.toEqual([expect.objectContaining({ partition: 0 })])
        await expect(flushed).resolves.toBeUndefined()

        const allBatches = rig.produced().flatMap(({ partitions }) => partitions)
        const p0Batches = allBatches.filter(({ partition }) => partition === 0)
        expect(allBatches.filter(({ partition }) => partition !== 0)).toHaveLength(0)
        expect(p0Batches).toHaveLength(2)
        const decoded = []
        for (const { batch } of p0Batches) {
          const { records } = await RecordBatchDecoder(new Decoder(batch))
          decoded.push(...records.map(({ value }) => String(value)))
        }
        expect(decoded).toEqual([p0PredecessorValue, 'p0-successor'])
        expect(node1Lookups).toBe(1)
        expect(node2Lookups).toBe(1)
        await expectReleased()
      } finally {
        rejectP2Lookup(terminalLookupFailure)
        releaseP0()
      }
    })

    test('a plain send does not exhaust retries when a retryable lookup failure loses its owner during metadata recovery', async () => {
      jest.useFakeTimers({ doNotFake: ['nextTick', 'setImmediate', 'queueMicrotask'] })
      const p0PredecessorValue = `p0-predecessor-${'x'.repeat(64)}`
      // The predecessor's request waits before its connection: it holds no place in a write
      // order, so the successor is blocked behind it.
      const p0Park = parkProduceOf('p0-predecessor')
      const releaseP0 = p0Park.release
      const nodes = [
        { id: 0, host: 'node0', port: 9092 },
        { id: 1, host: 'node1', port: 9093 },
      ]
      const cluster = producerScript(createScriptedCluster({ nodes }), {
        topic: TOPIC,
        partitions: 2,
      })
      const metadataAnswer = () => ({
        brokers: nodes.map(({ id, host, port }) => ({
          nodeId: id,
          host,
          port,
          rack: null,
        })),
        controllerId: 0,
        topics: [
          {
            errorCode: 0,
            name: TOPIC,
            topicId: TOPIC_ID,
            isInternal: false,
            topicAuthorizedOperations: -2147483648,
            partitions: [
              {
                errorCode: 0,
                partitionIndex: 0,
                leaderId: 0,
                leaderEpoch: 5,
                replicas: [0, 1],
                isr: [0, 1],
                offlineReplicas: [],
              },
              {
                errorCode: 0,
                partitionIndex: 1,
                leaderId: 1,
                leaderEpoch: 5,
                replicas: [0, 1],
                isr: [0, 1],
                offlineReplicas: [],
              },
            ],
          },
        ],
      })
      let holdRefresh = false
      let refreshEntered = false
      let refreshCount = 0
      let releaseRefresh
      const refreshHeld = new Promise((resolve) => {
        releaseRefresh = resolve
      })
      cluster.answer('Metadata', () => {
        if (!holdRefresh) return metadataAnswer()
        refreshCount += 1
        refreshEntered = true
        return refreshHeld.then(() => metadataAnswer())
      })
      const clusterConnect = jest.spyOn(Cluster.prototype, 'connect')
      // The held refresh must outlive p1's delivery timeout (5000 ms = linger + requestTimeout, the
      // least allowed), and the Metadata line ends a request 200 ms after the request timeout even
      // when the connection does not enforce it. So the refresh starts at 1900 ms, within 200 ms of
      // the linger, and its bound passes at 5100 ms, after p1's deadline.
      const producer = new Kafka({
        ...cluster.kafkaOptions(),
        requestTimeout: 3000,
        enforceRequestTimeout: false,
      }).producer({
        idempotent: false,
        batchSize: 64,
        deliveryTimeout: 5000,
        linger: 2000,
        retry: { retries: 0, initialRetryTime: 10, maxRetryTime: 10, factor: 0 },
      })
      await producer.connect()
      rig = new Rig(cluster, producer)
      const [clientCluster] = clusterConnect.mock.contexts
      expect(clientCluster).toBeDefined()

      const leaderUnavailable = createErrorFromCode(5)
      let p1LeaderLookups = 0
      const originalFindLeader = clientCluster.findLeaderForPartitions.bind(clientCluster)
      jest
        .spyOn(clientCluster, 'findLeaderForPartitions')
        .mockImplementation((topic, partitions) => {
          if (partitions.some((partition) => Number(partition) === 1)) {
            p1LeaderLookups += 1
            throw leaderUnavailable
          }
          return originalFindLeader(topic, partitions)
        })
      const originalWaitTurn = PartitionOrder.prototype.waitTurn
      let orderWaits = 0
      jest.spyOn(PartitionOrder.prototype, 'waitTurn').mockImplementation(function (entry) {
        orderWaits += 1
        return originalWaitTurn.call(this, entry)
      })

      try {
        const p1 = rig.producer
          .send({
            topic: TOPIC,
            messages: [{ value: 'p1-recovery-expiry', partition: 1 }],
          })
          .catch((failure) => failure)
        await waitFor(() => debit.mock.calls.length === 1)
        await jest.advanceTimersByTimeAsync(1000)

        const p0Predecessor = rig.producer.send({
          topic: TOPIC,
          messages: [{ value: p0PredecessorValue, partition: 0 }],
        })
        p0Predecessor.catch(() => {})
        await waitFor(p0Park.entered)
        expect(rig.produced()).toEqual([])
        await jest.advanceTimersByTimeAsync(900)

        let p0SuccessorSettled = false
        const p0Successor = rig.producer.send({
          topic: TOPIC,
          messages: [{ value: 'p0-successor', partition: 0 }],
        })
        p0Successor.then(
          () => {
            p0SuccessorSettled = true
          },
          () => {
            p0SuccessorSettled = true
          }
        )
        await waitFor(() => debit.mock.calls.length === 3)

        holdRefresh = true
        const flushed = rig.producer.flush()
        flushed.catch(() => {})
        await waitFor(() => refreshEntered)
        expect(refreshCount).toBe(1)
        expect(p1LeaderLookups).toBeGreaterThanOrEqual(1)

        await jest.advanceTimersByTimeAsync(3150)
        expect(await p1).toMatchObject({
          name: 'KafkaJSDeliveryTimeout',
          outcome: 'unsent',
          cause: leaderUnavailable,
        })
        expect(p0SuccessorSettled).toBe(false)
        expect(refreshCount).toBe(1)

        holdRefresh = false
        releaseRefresh()
        await waitFor(() => orderWaits === 1)
        await tick()
        expect(p0SuccessorSettled).toBe(false)
        expect(rig.produced()).toEqual([])

        releaseP0()
        await expect(p0Predecessor).resolves.toEqual([expect.objectContaining({ partition: 0 })])
        await expect(p0Successor).resolves.toEqual([expect.objectContaining({ partition: 0 })])
        await expect(flushed).resolves.toBeUndefined()

        const allBatches = rig.produced().flatMap(({ partitions }) => partitions)
        const p0Batches = allBatches.filter(({ partition }) => partition === 0)
        expect(allBatches.filter(({ partition }) => partition !== 0)).toHaveLength(0)
        expect(p0Batches).toHaveLength(2)
        const decoded = []
        for (const { batch } of p0Batches) {
          const { records } = await RecordBatchDecoder(new Decoder(batch))
          decoded.push(...records.map(({ value }) => String(value)))
        }
        expect(decoded).toEqual([p0PredecessorValue, 'p0-successor'])
        expect(refreshCount).toBe(1)
        await expectReleased()
      } finally {
        holdRefresh = false
        releaseRefresh()
        releaseP0()
      }
    })

    test('a plain send ignores an expired sibling lookup failure after a routed produce request completes', async () => {
      jest.useFakeTimers({ doNotFake: ['nextTick', 'setImmediate', 'queueMicrotask'] })
      const p0PredecessorValue = `p0-predecessor-${'x'.repeat(64)}`
      // The predecessor's request waits before its connection: it holds no place in a write
      // order, so the successor is blocked behind it.
      const p0Park = parkProduceOf('p0-predecessor')
      const releaseP0 = p0Park.release
      const nodes = [
        { id: 0, host: 'node0', port: 9092 },
        { id: 1, host: 'node1', port: 9093 },
        { id: 2, host: 'node2', port: 9094 },
      ]
      const cluster = producerScript(createScriptedCluster({ nodes }), {
        topic: TOPIC,
        partitions: 3,
      })
      cluster.answer('Metadata', () => ({
        brokers: nodes.map(({ id, host, port }) => ({
          nodeId: id,
          host,
          port,
          rack: null,
        })),
        controllerId: 0,
        topics: [
          {
            errorCode: 0,
            name: TOPIC,
            topicId: TOPIC_ID,
            isInternal: false,
            topicAuthorizedOperations: -2147483648,
            partitions: [
              {
                errorCode: 0,
                partitionIndex: 0,
                leaderId: 0,
                leaderEpoch: 5,
                replicas: [0, 1, 2],
                isr: [0, 1, 2],
                offlineReplicas: [],
              },
              {
                errorCode: 0,
                partitionIndex: 1,
                leaderId: 1,
                leaderEpoch: 5,
                replicas: [0, 1, 2],
                isr: [0, 1, 2],
                offlineReplicas: [],
              },
              {
                errorCode: 0,
                partitionIndex: 2,
                leaderId: 2,
                leaderEpoch: 5,
                replicas: [0, 1, 2],
                isr: [0, 1, 2],
                offlineReplicas: [],
              },
            ],
          },
        ],
      }))
      const okProduce = (topics) => ({
        responses: topics.map(({ partitions: entries, ...key }) => ({
          ...key,
          partitions: entries.map(({ partition }) => ({
            partition,
            errorCode: 0,
            baseOffset: '0',
            logAppendTime: '-1',
            logStartOffset: '0',
            leader: null,
          })),
        })),
        nodeEndpoints: [],
        throttleTime: 0,
      })
      let p2ProduceEntered = false
      let releaseP2Produce
      const p2ProduceHeld = new Promise((resolve) => {
        releaseP2Produce = resolve
      })
      cluster.answer('Produce', ({ topics }) => {
        const hasP2 = topics.some(({ partitions: entries }) =>
          entries.some(({ partition }) => partition === 2)
        )
        if (hasP2) {
          p2ProduceEntered = true
          return p2ProduceHeld.then(() => okProduce(topics))
        }
        return okProduce(topics)
      })
      const clusterConnect = jest.spyOn(Cluster.prototype, 'connect')
      const producer = new Kafka({
        ...cluster.kafkaOptions(),
        requestTimeout: 1000,
        enforceRequestTimeout: false,
      }).producer({
        idempotent: false,
        batchSize: 64,
        deliveryTimeout: 5000,
        linger: 2000,
        retry: { retries: 0, initialRetryTime: 10, maxRetryTime: 10, factor: 0 },
      })
      await producer.connect()
      rig = new Rig(cluster, producer)
      const [clientCluster] = clusterConnect.mock.contexts
      expect(clientCluster).toBeDefined()

      const retryableLookupFailure = new KafkaJSBrokerNotFound('Node 1 unavailable')
      let node1Lookups = 0
      const originalFindBroker = clientCluster.findBroker.bind(clientCluster)
      jest.spyOn(clientCluster, 'findBroker').mockImplementation((args) => {
        if (String(args?.nodeId) === '1') {
          node1Lookups += 1
          return Promise.reject(retryableLookupFailure)
        }
        return originalFindBroker(args)
      })
      const originalWaitTurn = PartitionOrder.prototype.waitTurn
      let orderWaits = 0
      jest.spyOn(PartitionOrder.prototype, 'waitTurn').mockImplementation(function (entry) {
        orderWaits += 1
        return originalWaitTurn.call(this, entry)
      })

      try {
        const p1 = rig.producer
          .send({
            topic: TOPIC,
            messages: [{ value: 'p1-expired-lookup', partition: 1 }],
          })
          .catch((failure) => failure)
        await waitFor(() => debit.mock.calls.length === 1)
        await jest.advanceTimersByTimeAsync(1000)

        const p0Predecessor = rig.producer.send({
          topic: TOPIC,
          messages: [{ value: p0PredecessorValue, partition: 0 }],
        })
        p0Predecessor.catch(() => {})
        await waitFor(p0Park.entered)
        expect(rig.produced()).toEqual([])
        await jest.advanceTimersByTimeAsync(500)

        let p0SuccessorSettled = false
        const p0Successor = rig.producer.send({
          topic: TOPIC,
          messages: [{ value: 'p0-successor', partition: 0 }],
        })
        p0Successor.then(
          () => {
            p0SuccessorSettled = true
          },
          () => {
            p0SuccessorSettled = true
          }
        )
        const p2 = rig.producer.send({
          topic: TOPIC,
          messages: [{ value: 'p2-routed-produce', partition: 2 }],
        })
        p2.catch(() => {})
        await waitFor(() => debit.mock.calls.length === 4)

        const flushed = rig.producer.flush()
        flushed.catch(() => {})
        await waitFor(() => node1Lookups === 1 && p2ProduceEntered)

        await jest.advanceTimersByTimeAsync(3500)
        expect(await p1).toMatchObject({
          name: 'KafkaJSDeliveryTimeout',
          outcome: 'unsent',
        })
        expect(p0SuccessorSettled).toBe(false)

        releaseP2Produce()
        await expect(p2).resolves.toEqual([expect.objectContaining({ partition: 2 })])
        await waitFor(() => orderWaits === 1)
        await tick()
        expect(p0SuccessorSettled).toBe(false)

        releaseP0()
        await expect(p0Predecessor).resolves.toEqual([expect.objectContaining({ partition: 0 })])
        await expect(p0Successor).resolves.toEqual([expect.objectContaining({ partition: 0 })])
        await expect(flushed).resolves.toBeUndefined()

        const allBatches = rig.produced().flatMap(({ partitions }) => partitions)
        const p0Batches = allBatches.filter(({ partition }) => partition === 0)
        const p2Batches = allBatches.filter(({ partition }) => partition === 2)
        expect(allBatches.filter(({ partition }) => partition === 1)).toHaveLength(0)
        expect(p2Batches).toHaveLength(1)
        expect(p0Batches).toHaveLength(2)
        const decodedP0 = []
        for (const { batch } of p0Batches) {
          const { records } = await RecordBatchDecoder(new Decoder(batch))
          decodedP0.push(...records.map(({ value }) => String(value)))
        }
        expect(decodedP0).toEqual([p0PredecessorValue, 'p0-successor'])
        const decodedP2 = []
        for (const { batch } of p2Batches) {
          const { records } = await RecordBatchDecoder(new Decoder(batch))
          decodedP2.push(...records.map(({ value }) => String(value)))
        }
        expect(decodedP2).toEqual(['p2-routed-produce'])
        expect(node1Lookups).toBe(1)
        await expectReleased()
      } finally {
        releaseP2Produce()
        releaseP0()
      }
    })

    test('a plain send exhausts retries when a retryable lookup failure still has a live owner after a routed produce request completes', async () => {
      jest.useFakeTimers({ doNotFake: ['nextTick', 'setImmediate', 'queueMicrotask'] })
      const p0PredecessorValue = `p0-predecessor-${'x'.repeat(64)}`
      // The predecessor's request waits before its connection: it holds no place in a write
      // order, so the successor is blocked behind it.
      const p0Park = parkProduceOf('p0-predecessor')
      const releaseP0 = p0Park.release
      const nodes = [
        { id: 0, host: 'node0', port: 9092 },
        { id: 1, host: 'node1', port: 9093 },
        { id: 2, host: 'node2', port: 9094 },
      ]
      const cluster = producerScript(createScriptedCluster({ nodes }), {
        topic: TOPIC,
        partitions: 3,
      })
      cluster.answer('Metadata', () => ({
        brokers: nodes.map(({ id, host, port }) => ({
          nodeId: id,
          host,
          port,
          rack: null,
        })),
        controllerId: 0,
        topics: [
          {
            errorCode: 0,
            name: TOPIC,
            topicId: TOPIC_ID,
            isInternal: false,
            topicAuthorizedOperations: -2147483648,
            partitions: [
              {
                errorCode: 0,
                partitionIndex: 0,
                leaderId: 0,
                leaderEpoch: 5,
                replicas: [0, 1, 2],
                isr: [0, 1, 2],
                offlineReplicas: [],
              },
              {
                errorCode: 0,
                partitionIndex: 1,
                leaderId: 1,
                leaderEpoch: 5,
                replicas: [0, 1, 2],
                isr: [0, 1, 2],
                offlineReplicas: [],
              },
              {
                errorCode: 0,
                partitionIndex: 2,
                leaderId: 2,
                leaderEpoch: 5,
                replicas: [0, 1, 2],
                isr: [0, 1, 2],
                offlineReplicas: [],
              },
            ],
          },
        ],
      }))
      const okProduce = (topics) => ({
        responses: topics.map(({ partitions: entries, ...key }) => ({
          ...key,
          partitions: entries.map(({ partition }) => ({
            partition,
            errorCode: 0,
            baseOffset: '0',
            logAppendTime: '-1',
            logStartOffset: '0',
            leader: null,
          })),
        })),
        nodeEndpoints: [],
        throttleTime: 0,
      })
      let p2ProduceEntered = false
      let releaseP2Produce
      const p2ProduceHeld = new Promise((resolve) => {
        releaseP2Produce = resolve
      })
      cluster.answer('Produce', ({ topics }) => {
        const hasP2 = topics.some(({ partitions: entries }) =>
          entries.some(({ partition }) => partition === 2)
        )
        if (hasP2) {
          p2ProduceEntered = true
          return p2ProduceHeld.then(() => okProduce(topics))
        }
        return okProduce(topics)
      })
      const clusterConnect = jest.spyOn(Cluster.prototype, 'connect')
      const producer = new Kafka({
        ...cluster.kafkaOptions(),
        requestTimeout: 1000,
        enforceRequestTimeout: false,
      }).producer({
        idempotent: false,
        batchSize: 64,
        deliveryTimeout: 5000,
        linger: 2000,
        retry: { retries: 0, initialRetryTime: 10, maxRetryTime: 10, factor: 0 },
      })
      await producer.connect()
      rig = new Rig(cluster, producer)
      const [clientCluster] = clusterConnect.mock.contexts
      expect(clientCluster).toBeDefined()

      const retryableLookupFailure = new KafkaJSBrokerNotFound('Node 1 unavailable')
      let node1Lookups = 0
      const originalFindBroker = clientCluster.findBroker.bind(clientCluster)
      jest.spyOn(clientCluster, 'findBroker').mockImplementation((args) => {
        if (String(args?.nodeId) === '1') {
          node1Lookups += 1
          return Promise.reject(retryableLookupFailure)
        }
        return originalFindBroker(args)
      })

      try {
        const p1 = rig.producer
          .send({
            topic: TOPIC,
            messages: [{ value: 'p1-live-lookup', partition: 1 }],
          })
          .catch((failure) => failure)
        await waitFor(() => debit.mock.calls.length === 1)
        await jest.advanceTimersByTimeAsync(1000)

        const p0Predecessor = rig.producer.send({
          topic: TOPIC,
          messages: [{ value: p0PredecessorValue, partition: 0 }],
        })
        p0Predecessor.catch(() => {})
        await waitFor(p0Park.entered)
        expect(rig.produced()).toEqual([])
        await jest.advanceTimersByTimeAsync(500)

        const p0Successor = rig.producer
          .send({
            topic: TOPIC,
            messages: [{ value: 'p0-successor', partition: 0 }],
          })
          .catch((failure) => failure)
        const p2 = rig.producer.send({
          topic: TOPIC,
          messages: [{ value: 'p2-routed-produce', partition: 2 }],
        })
        p2.catch(() => {})
        await waitFor(() => debit.mock.calls.length === 4)

        const flushed = rig.producer.flush()
        flushed.catch(() => {})
        await waitFor(() => node1Lookups === 1 && p2ProduceEntered)

        releaseP2Produce()
        await expect(p2).resolves.toEqual([expect.objectContaining({ partition: 2 })])

        const p1Failure = await p1
        const p0SuccessorFailure = await p0Successor
        expect(p1Failure).toBeInstanceOf(KafkaJSNumberOfRetriesExceeded)
        expect(p1Failure.cause).toBe(retryableLookupFailure)
        expect(p0SuccessorFailure).toBeInstanceOf(KafkaJSNumberOfRetriesExceeded)
        expect(p0SuccessorFailure.cause).toBe(retryableLookupFailure)

        releaseP0()
        await expect(p0Predecessor).resolves.toEqual([expect.objectContaining({ partition: 0 })])
        await expect(flushed).resolves.toBeUndefined()

        const allBatches = rig.produced().flatMap(({ partitions }) => partitions)
        const p0Batches = allBatches.filter(({ partition }) => partition === 0)
        const p2Batches = allBatches.filter(({ partition }) => partition === 2)
        expect(allBatches.filter(({ partition }) => partition === 1)).toHaveLength(0)
        expect(p2Batches).toHaveLength(1)
        expect(p0Batches).toHaveLength(1)
        expect(node1Lookups).toBe(1)
        await expectReleased()
      } finally {
        releaseP2Produce()
        releaseP0()
      }
    })

    test.each(['throwing message getter', 're-entrant category getter'])(
      'keeps a transactional codec error with a %s opaque and leaves the producer usable',
      async (kind) => {
        let getterCalls = 0
        let nestedCall = null
        rig = await Rig.start({ transactionalId: 'opaque-codec-error' }, { profile: 'tv2' })
        rig.cluster.answer('EndTxn', () => ({ throttleTime: 0 }))
        rig.cluster.answer('InitProducerId', ({ producerEpoch }) => ({
          throttleTime: 0,
          producerId: '1000',
          producerEpoch: producerEpoch + 1,
        }))
        const { producer } = rig
        const thrown = new Error('original')
        if (kind === 'throwing message getter') {
          Object.defineProperty(thrown, 'message', {
            get() {
              getterCalls += 1
              throw new Error('secondary getter failure')
            },
          })
        } else {
          Object.defineProperty(thrown, 'category', {
            get() {
              getterCalls += 1
              nestedCall = producer.send({ topic: TOPIC, messages: MESSAGES })
              return 'applicationRecoverable'
            },
          })
        }
        CompressionCodecs[CompressionTypes.GZIP] = () => ({
          ...gzip,
          compress: () => Promise.reject(thrown),
        })

        const transaction = await producer.transaction()
        const error = await transaction
          .send({ topic: TOPIC, messages: MESSAGES, ...compressed })
          .catch((failure) => failure)

        expect(getterCalls).toBe(0)
        expect(nestedCall).toBeNull()
        expect(error).toBeInstanceOf(KafkaJSTransactionAbortableError)
        expect(error.cause).toBe(thrown)
        const endTxnsBefore = apiCount('EndTxn')
        await expect(transaction.commit()).rejects.toBe(error)
        expect(apiCount('EndTxn')).toBe(endTxnsBefore)
        await expect(transaction.abort()).resolves.toBeUndefined()

        const next = await producer.transaction()
        await expect(next.send({ topic: TOPIC, messages: MESSAGES })).resolves.toHaveLength(1)
        await expect(next.commit()).resolves.toBeUndefined()
        await expectReleased()
        await rig.close()
        rig = null
        expect(getterCalls).toBe(0)
        expect(nestedCall).toBeNull()
      }
    )

    test('keeps a fatal transactional codec error with a throwing cause getter opaque and arms the intended fatal wrapper', async () => {
      let causeReads = 0
      rig = await Rig.start({ transactionalId: 'opaque-fatal-codec-error' }, { profile: 'tv2' })
      rig.cluster.answer('EndTxn', () => ({ throttleTime: 0 }))
      rig.cluster.answer('InitProducerId', ({ producerEpoch }) => ({
        throttleTime: 0,
        producerId: '1000',
        producerEpoch: producerEpoch + 1,
      }))
      const { producer } = rig
      const thrown = new KafkaJSApplicationRecoverableError('fatal codec error')
      Object.defineProperty(thrown, 'cause', {
        get() {
          causeReads += 1
          throw new Error('cause getter threw')
        },
      })
      CompressionCodecs[CompressionTypes.GZIP] = () => ({
        ...gzip,
        compress: () => Promise.reject(thrown),
      })

      const transaction = await producer.transaction()
      const error = await transaction
        .send({ topic: TOPIC, messages: MESSAGES, ...compressed })
        .catch((failure) => failure)

      expect(causeReads).toBe(0)
      expect(error).toBeInstanceOf(KafkaJSApplicationRecoverableError)
      expect(error.message).toBe(
        'A custom compression codec failed with a fatal error inside a transaction'
      )
      expect(error.cause).toBe(thrown)
      const endTxnsBefore = apiCount('EndTxn')
      await expect(transaction.commit()).rejects.toBe(error)
      expect(apiCount('EndTxn')).toBe(endTxnsBefore)
      await expect(transaction.abort()).rejects.toBe(error)
      await expect(producer.transaction()).rejects.toBe(error)
      await expectReleased()
      await rig.close()
      rig = null
      expect(causeReads).toBe(0)
    })

    test.each([
      ['ordinary Error', () => new Error('codec failed'), false],
      [
        'misleading numeric code',
        () => Object.assign(new Error('fenced lookalike'), { code: 90 }),
        false,
      ],
      [
        'KafkaJSProducerClosedError',
        () => new KafkaJSProducerClosedError('other producer closed', { outcome: 'unsent' }),
        false,
      ],
      [
        'KafkaJSRecordTooLargeError',
        () =>
          new KafkaJSRecordTooLargeError('record too large', {
            reason: 'maxRequestSize',
            scope: 'record',
            size: 100,
            limit: 50,
          }),
        false,
      ],
      [
        'KafkaJSApplicationRecoverableError',
        () => new KafkaJSApplicationRecoverableError('fatal codec error'),
        true,
      ],
      [
        'KafkaJSNonRetriableError wrapping KafkaJSNumberOfRetriesExceeded',
        () =>
          new KafkaJSNonRetriableError('wrapped exhaustion', {
            cause: new KafkaJSNumberOfRetriesExceeded(new Error('retriable'), {
              retryCount: 2,
              retryTime: 10,
            }),
          }),
        false,
      ],
      [
        'KafkaJSApplicationRecoverableError wrapping KafkaJSNumberOfRetriesExceeded',
        () =>
          new KafkaJSApplicationRecoverableError('fatal over exhaustion', {
            cause: new KafkaJSNumberOfRetriesExceeded(new Error('retriable'), {
              retryCount: 2,
              retryTime: 10,
            }),
          }),
        true,
      ],
      [
        'KafkaJSNonRetriableError wrapping KafkaJSApplicationRecoverableError wrapping KafkaJSNumberOfRetriesExceeded',
        () =>
          new KafkaJSNonRetriableError('generic over explicit over exhaustion', {
            cause: new KafkaJSApplicationRecoverableError('fatal over exhaustion', {
              cause: new KafkaJSNumberOfRetriesExceeded(new Error('retriable'), {
                retryCount: 2,
                retryTime: 10,
              }),
            }),
          }),
        false,
      ],
    ])(
      'in a transaction a codec rejecting with %s preserves its transaction state',
      async (_, makeError, fatal) => {
        const thrown = makeError()
        CompressionCodecs[CompressionTypes.GZIP] = () => ({
          ...gzip,
          compress: () => Promise.reject(thrown),
        })
        rig = await Rig.start({ transactionalId: 'codec-txn-state' }, { profile: 'tv2' })
        rig.cluster.answer('EndTxn', () => ({ throttleTime: 0 }))
        rig.cluster.answer('InitProducerId', ({ producerEpoch }) => ({
          throttleTime: 0,
          producerId: '1000',
          producerEpoch: producerEpoch + 1,
        }))
        const { producer } = rig
        const transaction = await producer.transaction()

        const error = await transaction
          .send({ topic: TOPIC, messages: MESSAGES, ...compressed })
          .catch((failure) => failure)

        expect(error).toBeInstanceOf(
          fatal ? KafkaJSApplicationRecoverableError : KafkaJSTransactionAbortableError
        )
        expect(error.cause).toBe(thrown)
        if (fatal) {
          await expect(transaction.abort()).rejects.toBeInstanceOf(
            KafkaJSApplicationRecoverableError
          )
          await expect(producer.transaction()).rejects.toBeInstanceOf(
            KafkaJSApplicationRecoverableError
          )
        } else {
          const endTxnsBefore = apiCount('EndTxn')
          await expect(transaction.commit()).rejects.toBe(error)
          expect(apiCount('EndTxn')).toBe(endTxnsBefore)
          await expect(transaction.abort()).resolves.toBeUndefined()
          const next = await producer.transaction()
          await expect(next.send({ topic: TOPIC, messages: MESSAGES })).resolves.toHaveLength(1)
          await expect(next.commit()).resolves.toBeUndefined()
        }
        await expectReleased()
      }
    )

    test('graceful disconnect aborts an open transaction when a pending codec rejects with a throwing code getter', async () => {
      let codeReads = 0
      const thrown = new Error('codec failed during disconnect')
      Object.defineProperty(thrown, 'code', {
        get() {
          codeReads += 1
          throw new Error('code getter threw')
        },
      })
      let rejectCodec
      let entered = false
      const parked = new Promise((_, reject) => {
        rejectCodec = reject
      })
      CompressionCodecs[CompressionTypes.GZIP] = () => ({
        ...gzip,
        async compress() {
          entered = true
          return parked
        },
      })
      const endTxns = []
      rig = await Rig.start(
        { transactionalId: 'disconnect-throwing-code', linger: 0 },
        { profile: 'tv2' }
      )
      rig.cluster.answer('EndTxn', ({ producerId, producerEpoch, transactionResult }) => {
        endTxns.push(transactionResult)
        return { throttleTime: 0, producerId, producerEpoch: producerEpoch + 1 }
      })
      rig.cluster.answer('InitProducerId', ({ producerEpoch }) => ({
        throttleTime: 0,
        producerId: '1000',
        producerEpoch: producerEpoch + 1,
      }))
      const transaction = await rig.producer.transaction()
      await expect(
        transaction.send({ topic: TOPIC, messages: [{ value: 'first-record', partition: 0 }] })
      ).resolves.toHaveLength(1)

      const second = transaction
        .send({
          topic: TOPIC,
          messages: [{ value: 'second-record', partition: 0 }],
          ...compressed,
        })
        .catch((error) => error)
      await waitFor(() => entered)

      const committed = transaction.commit().catch((error) => error)
      const disconnected = rig.producer.disconnect()
      rejectCodec(thrown)

      const sendError = await second
      const commitError = await committed
      await expect(disconnected).resolves.toBeUndefined()
      expect(sendError).toBeInstanceOf(KafkaJSTransactionAbortableError)
      expect(sendError.cause).toBe(thrown)
      expect(commitError).toBe(sendError)
      expect(codeReads).toBe(0)
      expect(endTxns).toEqual([false])
      await expectReleased()
    })

    test('an independent abort of an abort-only transaction settles without waiting for a pending codec', async () => {
      jest.useFakeTimers({ doNotFake: ['nextTick', 'setImmediate', 'queueMicrotask'] })
      const held = holdCodec()
      rig = await Rig.start(
        { transactionalId: 'abort-only', linger: 0, maxRequestSize: 4096 },
        { profile: 'tv2' }
      )
      // No throttle on the frozen clock; an epoch bump answers one epoch up, as the coordinator does.
      rig.cluster.answer('EndTxn', () => ({ throttleTime: 0 }))
      rig.cluster.answer('InitProducerId', ({ producerEpoch }) => ({
        throttleTime: 0,
        producerId: '1000',
        producerEpoch: producerEpoch + 1,
      }))
      const { producer } = rig
      const transaction = await producer.transaction()
      const connected = jest.getTimerCount()
      const delivery = transaction
        .send({ topic: TOPIC, messages: MESSAGES, ...compressed })
        .catch((error) => error)
      try {
        await waitFor(() => held.compress.mock.calls.length === 1)
        const refused = await transaction
          .send({ topic: TOPIC, messages: [{ value: 'x'.repeat(5000) }] })
          .catch((error) => error)
        expect(refused).toMatchObject({ name: 'KafkaJSRecordTooLargeError' })
        expect(transaction.isActive()).toBe(false)

        expect(await outcome(transaction.abort())).toEqual({
          status: 'fulfilled',
          value: undefined,
        })
        expect(held.compress.mock.calls).toHaveLength(1)
        expect(await delivery).toMatchObject({
          name: 'KafkaJSTransactionAbortableError',
          message: 'The transaction was aborted while this batch was waiting to be sent',
        })
        await expectReleased()
        expect(produceRequests()).toEqual([])
        held.release()
        await held.finished
        await tick()
        expect(produceRequests()).toEqual([])
        await expectReleased()
        expect(jest.getTimerCount()).toBe(connected)
      } finally {
        held.release()
      }
    })

    test.each(['tv1', 'tv2'])(
      'under %s an abort during the compression of a retry an earlier attempt wrote moves the next transaction to a new epoch',
      async (profile) => {
        jest.useFakeTimers({ doNotFake: ['nextTick', 'setImmediate', 'queueMicrotask'] })
        let compressions = 0
        let release
        const held = new Promise((resolve) => {
          release = resolve
        })
        CompressionCodecs[CompressionTypes.GZIP] = () => ({
          ...gzip,
          async compress(encoder, ...rest) {
            compressions += 1
            if (compressions === 2) await held
            return gzip.compress(encoder, ...rest)
          },
        })
        rig = await Rig.start({ transactionalId: 'written-retry', linger: 0 }, { profile })
        // No throttle on the frozen clock; the coordinator bumps the epoch as Kafka does.
        rig.cluster.answer('EndTxn', ({ producerId, producerEpoch }) =>
          profile === 'tv2'
            ? { throttleTime: 0, producerId, producerEpoch: producerEpoch + 1 }
            : { throttleTime: 0 }
        )
        rig.cluster.answer('InitProducerId', ({ producerEpoch }) => ({
          throttleTime: 0,
          producerId: '4000',
          producerEpoch: producerEpoch + 1,
        }))
        rig.cluster.answer('AddPartitionsToTxn', ({ topics }) => ({
          throttleTime: 0,
          errors: topics.map((entry) => ({
            topic: entry.topic,
            partitionErrors: entry.partitions.map((partition) => ({ partition, errorCode: 0 })),
          })),
        }))
        let answers = 0
        // REQUEST_TIMED_OUT once: the first attempt is written, then retried.
        answerProduce(() => (answers++ === 0 ? 7 : 0))
        const transaction = await rig.producer.transaction()
        const inits = apiCount('InitProducerId')
        const delivery = transaction
          .send({ topic: TOPIC, messages: [{ value: VALUE, partition: 0 }], ...compressed })
          .catch((error) => error)
        try {
          await waitFor(() => answers === 1)
          await jest.advanceTimersByTimeAsync(1000)
          await waitFor(() => compressions === 2)
          expect(produceRequests()).toHaveLength(1)

          expect(await outcome(transaction.abort())).toEqual({
            status: 'fulfilled',
            value: undefined,
          })
          expect(await delivery).toMatchObject({ name: 'KafkaJSTransactionAbortableError' })
          release()
          const next = await rig.producer.transaction()
          await expect(
            next.send({ topic: TOPIC, messages: [{ value: 'next-record', partition: 0 }] })
          ).resolves.toHaveLength(1)
          await next.commit()

          const frames = rig.produced().flatMap(({ partitions }) => partitions)
          expect(frames).toHaveLength(2)
          const [spent, fresh] = frames
          expect(fresh.producerId).toBe(spent.producerId)
          expect(fresh.epoch).toBe(spent.epoch + 1)
          expect(fresh.sequence).toBe(0)
          // Transaction version 2 adopts the epoch its EndTxn hands back; version 1 bumps it.
          expect(apiCount('InitProducerId') - inits).toBe(profile === 'tv2' ? 0 : 1)
          await expectReleased()
        } finally {
          release()
        }
      }
    )

    test.each(PATHS)(
      'on %s expires a held codec, releases its debit and delivers again before it resolves',
      async (_, options) => {
        jest.useFakeTimers({ doNotFake: ['nextTick', 'setImmediate', 'queueMicrotask'] })
        const held = holdCodec()
        // The least deliveryTimeout accepted: linger 0 plus the 5000 ms requestTimeout.
        rig = await Rig.start({ ...options, deliveryTimeout: 5000, linger: 0 })
        const connected = jest.getTimerCount()
        const send = (extra) =>
          rig.producer.send({ topic: TOPIC, messages: [{ value: VALUE, partition: 0 }], ...extra })
        const expired = send(compressed).catch((error) => error)
        try {
          await waitFor(() => held.compress.mock.calls.length === 1)
          expect(acquire.mock.contexts[0].debts).toBeGreaterThan(0)
          await jest.advanceTimersByTimeAsync(5000)
          expect(await expired).toMatchObject({ name: 'KafkaJSDeliveryTimeout', outcome: 'unsent' })
          expect(rig.produced()).toEqual([])
          await expectReleased()
          await expect(send()).resolves.toHaveLength(1)
          expect(rig.produced()).toHaveLength(1)
          held.release()
          await held.finished
          await tick()
          expect(rig.produced()).toHaveLength(1)
          expect(jest.getTimerCount()).toBe(connected)
        } finally {
          held.release()
        }
      }
    )

    test.each(PATHS)(
      'on %s compresses partitions concurrently and expiry cancels every held codec',
      async (_, options) => {
        jest.useFakeTimers({ doNotFake: ['nextTick', 'setImmediate', 'queueMicrotask'] })
        const held = holdCodec()
        rig = await Rig.start({ ...options, deliveryTimeout: 5000, linger: 0 }, { partitions: 2 })
        const send = (extra) =>
          rig.producer.send({
            topic: TOPIC,
            messages: [
              { value: VALUE, partition: 0 },
              { value: VALUE, partition: 1 },
            ],
            ...extra,
          })
        const expired = send(compressed).catch((error) => error)
        try {
          // Both partitions' compressors run before either resolves
          await waitFor(() => held.compress.mock.calls.length === 2)
          await jest.advanceTimersByTimeAsync(5000)
          expect(await expired).toMatchObject({ name: 'KafkaJSDeliveryTimeout', outcome: 'unsent' })
          await expectReleased()
          await expect(send()).resolves.toHaveLength(2)
          expect(rig.produced()).toHaveLength(1)
        } finally {
          held.release()
        }
      }
    )

    test.each(PATHS)(
      'on %s releases expired batches and producer for collection while a compressor promise stays rooted',
      async (_, options) => {
        const gc = exposedGc()
        jest.useFakeTimers({ doNotFake: ['nextTick', 'setImmediate', 'queueMicrotask'] })
        const neverSettling = new Promise(() => {})
        let compressCalls = 0
        CompressionCodecs[CompressionTypes.GZIP] = () => ({
          ...gzip,
          compress: () => {
            compressCalls += 1
            return neverSettling
          },
        })

        const expireOne = async (producer, expectedCall) => {
          const expired = producer
            .send({ topic: TOPIC, messages: [{ value: VALUE, partition: 0 }], ...compressed })
            .catch((error) => error)
          await waitFor(() => compressCalls === expectedCall)
          await jest.advanceTimersByTimeAsync(5000)
          expect(await expired).toMatchObject({
            name: 'KafkaJSDeliveryTimeout',
            outcome: 'unsent',
          })
        }

        const runAndDrop = async () => {
          const localRig = await Rig.start({ ...options, deliveryTimeout: 5000, linger: 0 })
          const ref = new WeakRef(localRig.producer)
          const batchRefs = []
          const originalEnqueue = PartitionOrder.prototype.enqueue
          const enqueueSpy = jest
            .spyOn(PartitionOrder.prototype, 'enqueue')
            .mockImplementation(function (delivery) {
              if (batchRefs.length < 3) batchRefs.push(new WeakRef(delivery.batch))
              return originalEnqueue.call(this, delivery)
            })
          try {
            for (let i = 0; i < 3; i += 1) {
              await expireOne(localRig.producer, i + 1)
            }
            enqueueSpy.mockRestore()
            acquire.mockClear()
            debit.mockClear()
            for (let i = 0; i < 5 && batchRefs.some((b) => b.deref() !== undefined); i += 1) {
              await tick()
              gc()
            }
            expect(batchRefs).toHaveLength(3)
            for (const batchRef of batchRefs) expect(batchRef.deref()).toBeUndefined()
            await expect(
              localRig.producer.send({
                topic: TOPIC,
                messages: [{ value: VALUE, partition: 0 }],
              })
            ).resolves.toHaveLength(1)
          } finally {
            enqueueSpy.mockRestore()
            await localRig.close()
          }
          return ref
        }

        const producerRef = await runAndDrop()
        acquire.mockClear()
        debit.mockClear()
        for (let i = 0; i < 5 && producerRef.deref() !== undefined; i += 1) {
          await tick()
          gc()
        }
        expect(producerRef.deref()).toBeUndefined()
        expect(neverSettling).toBeInstanceOf(Promise)
      }
    )

    test.each(['partitioner', 'codec factory', 'compressor'])(
      'refuses nested producer and transaction calls from a %s',
      async (extension) => {
        jest.useFakeTimers({ doNotFake: ['nextTick', 'setImmediate', 'queueMicrotask'] })
        let results
        let entered = false
        let continueCodec
        const continuation = new Promise((resolve) => {
          continueCodec = resolve
        })
        const createPartitioner =
          extension === 'partitioner'
            ? () =>
                ({ message }) => {
                  if (message.value === VALUE) results = nested()
                  return 0
                }
            : undefined
        if (extension !== 'partitioner') {
          CompressionCodecs[CompressionTypes.GZIP] = () => {
            if (extension === 'codec factory') results = nested()
            return {
              ...gzip,
              async compress(encoder) {
                if (extension === 'compressor') {
                  entered = true
                  await continuation
                  results = nested()
                  await results
                }
                return gzip.compress(encoder)
              },
            }
          }
        }
        rig = await Rig.start(
          {
            transactionalId: 'callback',
            createPartitioner,
            deliveryTimeout: 10000,
            linger: 0,
          },
          { profile: 'tv2' }
        )
        const { producer } = rig
        const transaction = await producer.transaction()
        const request = { topic: TOPIC, messages: MESSAGES }
        const nested = () =>
          Promise.allSettled([
            producer.send(request),
            producer.sendBatch({ topicMessages: [request] }),
            producer.flush(),
            producer.disconnect({ timeout: 0 }),
            producer.connect(),
            producer.transaction(),
            transaction.send(request),
            transaction.sendBatch({ topicMessages: [request] }),
            transaction.sendOffsets({}),
            transaction.commit(),
            transaction.abort(),
          ])
        const sent = transaction.send(
          extension === 'partitioner' ? request : { ...request, ...compressed }
        )
        const committed = transaction.commit()
        if (extension === 'compressor') {
          await waitFor(() => entered)
          expect(await outcome(committed, 5)).toEqual({ status: 'pending' })
        }
        const own = producer.send({ topic: TOPIC, messages: [{ value: 'independent' }] })
        continueCodec()

        const deliveries = await settled(Promise.all([sent, committed, own]))
        expect(deliveries).toMatchObject({ status: 'fulfilled' })
        const refusals = await results
        expect(refusals).toHaveLength(11)
        for (const result of refusals) {
          expect(result.status).toBe('rejected')
          expect(result.reason).toBeInstanceOf(KafkaJSNonRetriableError)
          expect(result.reason.message).toMatch(/cannot call its own producer or transaction/)
        }
        expect(produceRequests()).toHaveLength(2)
        expect(acquire).toHaveBeenCalledTimes(2)
        await expectReleased()
      }
    )

    test('an ended abort leaves the next transaction to flush its own batch', async () => {
      jest.useFakeTimers({ doNotFake: ['nextTick', 'setImmediate', 'queueMicrotask'] })
      rig = await Rig.start({ transactionalId: 'old-abort', linger: 60000 }, { profile: 'tv2' })
      const first = await rig.producer.transaction()
      await first.abort()
      const next = await rig.producer.transaction()
      const sent = next.send({ topic: TOPIC, messages: MESSAGES })
      await waitFor(() => debit.mock.calls.length === 1)
      const timerCount = jest.getTimerCount()
      expect(timerCount).toBeGreaterThan(0)
      const flush = jest.spyOn(Accumulator.prototype, 'flush')

      await expect(first.abort()).rejects.toThrow('transaction once ended')
      expect(flush).not.toHaveBeenCalled()
      expect(jest.getTimerCount()).toBe(timerCount)
      expect(produceRequests()).toEqual([])
      await next.commit()
      await expect(sent).resolves.toHaveLength(1)
      expect(produceRequests()).toHaveLength(1)
      await expectReleased()
    })

    test('freezes public built-in codecs while keeping replacement registration', async () => {
      for (const type of [1, 2, 3, 4].filter(runs)) {
        const codec = CompressionCodecs[type]()
        const original = codec.compress
        expect(Object.isFrozen(codec)).toBe(true)
        expect(Reflect.set(codec, 'compress', jest.fn())).toBe(false)
        expect(codec.compress).toBe(original)
      }
      const compress = jest.fn((encoder) => gzip.compress(encoder))
      CompressionCodecs[CompressionTypes.GZIP] = () => ({ ...gzip, compress })
      rig = await Rig.start()
      await expect(
        rig.producer.send({ topic: TOPIC, messages: MESSAGES, ...compressed })
      ).resolves.toHaveLength(1)
      expect(compress).toHaveBeenCalledTimes(1)
      await expectReleased()
    })

    test.each(externalActions)(
      'an independent %s owns the outcome of a pending codec',
      async (action) => {
        jest.useFakeTimers({ doNotFake: ['nextTick', 'setImmediate', 'queueMicrotask'] })
        const held = holdCodec()
        rig = await Rig.start({ transactionalId: 'external-end', linger: 0 }, { profile: 'tv2' })
        // The default EndTxn vector throttles the next transaction on the frozen clock.
        rig.cluster.answer('EndTxn', () => ({ throttleTime: 0 }))
        const { producer } = rig
        const transaction = await producer.transaction()
        const connected = jest.getTimerCount()
        const inits = apiCount('InitProducerId')
        const sent = transaction.send({ topic: TOPIC, messages: MESSAGES, ...compressed })
        const delivery = sent.catch((error) => error)
        try {
          await waitFor(() => held.compress.mock.calls.length === 1)
          const ending = endFromOutside(transaction, action)

          if (dropsUnwritten(action)) {
            // The end settles while the codec is still held: nothing waits for its promise.
            expect(await outcome(ending)).toEqual({ status: 'fulfilled', value: undefined })
            expect(held.compress.mock.calls).toHaveLength(1)
            const error = await delivery
            expect(error).toBeInstanceOf(Error)
            if (action === 'abort') {
              expect(error).toMatchObject({
                name: 'KafkaJSTransactionAbortableError',
                message: 'The transaction was aborted while this batch was waiting to be sent',
              })
              expect(transaction.isActive()).toBe(false)
            }
            await expectReleased()
            expect(produceRequests()).toEqual([])
            // A late resolution of the codec writes nothing and holds no debit.
            held.release()
            await held.finished
            await tick()
            expect(produceRequests()).toEqual([])
            await expectReleased()
            if (action === 'abort') {
              const next = await producer.transaction()
              await expect(next.send({ topic: TOPIC, messages: MESSAGES })).resolves.toHaveLength(1)
              await next.commit()
              expect(produceRequests()).toHaveLength(1)
              // The revoked batch was never written: its range is given back, and no epoch bump.
              const [written] = rig.produced().flatMap(({ partitions }) => partitions)
              expect(written.sequence).toBe(0)
              expect(apiCount('InitProducerId')).toBe(inits)
              await expectReleased()
            }
          } else {
            expect(await outcome(ending, 5)).toEqual({ status: 'pending' })
            expect(produceRequests()).toEqual([])
            held.release()
            await ending
            expect(await delivery).toHaveLength(1)
            expect(produceRequests()).toHaveLength(1)
            await expectReleased()
          }
          expect(jest.getTimerCount()).toBe(closes(action) ? 0 : connected)
        } finally {
          held.release()
        }
      }
    )

    test.each(externalActions)(
      'an independent %s drains or cancels a transaction waiting for admission',
      async (action) => {
        jest.useFakeTimers({ doNotFake: ['nextTick', 'setImmediate', 'queueMicrotask'] })
        rig = await Rig.start(
          { transactionalId: 'admission-end', linger: 60000, bufferMemory: 4096 },
          { profile: 'tv2' }
        )
        const transaction = await rig.producer.transaction()
        const connected = jest.getTimerCount()
        const send = (marker) =>
          transaction
            .send({ topic: TOPIC, messages: [{ value: marker.repeat(1500), partition: 0 }] })
            .catch((error) => error)
        const first = send('x')
        await waitFor(() => debit.mock.calls.length === 1)
        const [admission] = acquire.mock.contexts
        const second = send('y')
        expect(admission.waitingBytes).toBeGreaterThan(0)
        expect(produceRequests()).toEqual([])

        await endFromOutside(transaction, action)
        // The first send lingers in the accumulator; the second is still waiting for admission.
        const delivered = []
        if (dropsUnwritten(action)) expect(await first).toBeInstanceOf(Error)
        else delivered.push(['x', await first])
        if (dropsUnqueued(action)) expect(await second).toBeInstanceOf(Error)
        else delivered.push(['y', await second])
        const records = rig.produced().flatMap(({ partitions }) => partitions)
        expect(records.map(({ count }) => count)).toEqual(delivered.map(() => 1))
        delivered.forEach(([marker, metadata], index) => {
          expect(metadata).toHaveLength(1)
          expect(records[index].body.includes(Buffer.from(marker.repeat(1500)))).toBe(true)
        })
        await expectReleased()
        expect(jest.getTimerCount()).toBe(closes(action) ? 0 : connected + timerChange[action])
      }
    )

    test.each(externalActions)(
      'an independent %s drains or cancels a transaction waiting to route',
      async (action) => {
        jest.useFakeTimers({ doNotFake: ['nextTick', 'setImmediate', 'queueMicrotask'] })
        rig = await Rig.start({ transactionalId: 'routing-end', linger: 0 }, { profile: 'tv2' })
        const transaction = await rig.producer.transaction()
        const connected = jest.getTimerCount()
        let release
        let entered = false
        const route = new Promise((resolve) => {
          release = resolve
        })
        const refresh = Cluster.prototype.refreshMetadataIfNecessary
        jest
          .spyOn(Cluster.prototype, 'refreshMetadataIfNecessary')
          .mockImplementationOnce(async function (...args) {
            entered = true
            await route
            return refresh.apply(this, args)
          })
        const delivery = transaction
          .send({ topic: TOPIC, messages: MESSAGES })
          .catch((error) => error)
        try {
          await waitFor(() => entered)
          expect(acquire.mock.contexts[0].reserved).toBeGreaterThan(0)
          expect(produceRequests()).toEqual([])
          const ending = endFromOutside(transaction, action)
          release()
          await ending
          if (dropsUnqueued(action)) {
            expect(await delivery).toBeInstanceOf(Error)
            expect(produceRequests()).toEqual([])
          } else {
            expect(await delivery).toHaveLength(1)
            expect(produceRequests()).toHaveLength(1)
          }
          await expectReleased()
          expect(jest.getTimerCount()).toBe(closes(action) ? 0 : connected + timerChange[action])
        } finally {
          release()
        }
      }
    )
  })
})
