const { protocol } = require('./index')
const { Types } = require('../../message/compression')

const TOPIC_ID = '00000000-0000-4000-8000-000000000001'

/** A codec factory whose compressor settles only when the test says so. */
const heldCodec = () => {
  const codec = { started: false }
  codec.done = new Promise((resolve, reject) => Object.assign(codec, { resolve, reject }))
  codec.factory = () => ({
    compress: (encoder) => {
      codec.started = true
      return codec.done.then(() => encoder.buffer)
    },
  })
  return codec
}

const encode = (version, codecs) => {
  const topicData = [
    {
      topic: 'topic',
      partitions: codecs.map((codec, partition) => ({
        partition,
        firstSequence: 0,
        messages: [{ value: `value-${partition}`, timestamp: 1 }],
        compressionCodec: codec.factory,
      })),
    },
  ]
  const { request } = protocol({ version })({
    acks: -1,
    timeout: 1000,
    compression: Types.GZIP,
    topicData,
    topicIds: new Map([['topic', TOPIC_ID]]),
  })
  return request.encode()
}

describe('Protocol > Requests > Produce > parallel partition encoding', () => {
  it.each([3, 9, 13])('v%s compresses at most four partitions at once', async (version) => {
    const codecs = Array.from({ length: 6 }, heldCodec)
    const encoded = encode(version, codecs)
    await new Promise(setImmediate)
    expect(codecs.map(({ started }) => started)).toEqual([true, true, true, true, false, false])
    codecs[3].resolve()
    await new Promise(setImmediate)
    expect(codecs[4].started).toBe(true)
    codecs.forEach((codec) => codec.resolve())
    await expect(encoded).resolves.toBeDefined()
  })

  it.each([3, 9, 13])(
    'v%s fails with an earlier partition without waiting for a later one',
    async (version) => {
      const codecs = [heldCodec(), heldCodec()] // the second never settles
      const encoded = encode(version, codecs)
      codecs[0].reject(new Error('first'))
      await expect(encoded).rejects.toThrow('first')
    }
  )

  it.each([3, 9, 13])('v%s throws the first failure in partition order', async (version) => {
    const codecs = [heldCodec(), heldCodec(), heldCodec()]
    const encoded = encode(version, codecs)
    codecs[2].reject(new Error('third'))
    await new Promise(setImmediate)
    codecs[1].reject(new Error('second'))
    codecs[0].resolve()
    await expect(encoded).rejects.toThrow('second')
  })
})
