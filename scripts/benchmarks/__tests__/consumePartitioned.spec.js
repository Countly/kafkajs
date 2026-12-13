const { partitionedProducer } = require('../consumeCoverage')
const { validateArgs, run } = require('../consumePartitioned')

test('the inherited corpus uses a balanced sequence in both independent runs', async () => {
  const argv = process.argv
  let throughput
  let sizing
  try {
    process.argv = [...argv, '--partitions', '1000']
    jest.isolateModules(() => {
      throughput = require('../consumeThroughput')
    })
    process.argv.push('--rss')
    jest.isolateModules(() => {
      sizing = require('../consumeThroughput')
    })
  } finally {
    process.argv = argv
  }
  for (const driver of [throughput, throughput, sizing]) {
    let sent = 0
    const counts = Array(1000).fill(0)
    const disconnect = jest.fn(async () => {})
    const producer = {
      connect: async () => {},
      disconnect,
      send: async ({ messages }) => {
        for (const m of messages) {
          if (m.partition !== sent % 1000 || m.value.length !== 200)
            throw new Error(`unexpected record ${sent}`)
          counts[m.partition]++
          sent++
        }
      },
    }
    const kafka = { producer: () => producer }
    const client = partitionedProducer(kafka, 1000, driver === sizing)
    if (driver === sizing) expect(client).toBe(kafka)
    await driver.produceCorpus(client)
    expect(sent).toBe(200000)
    expect(counts).toEqual(Array(1000).fill(200))
    expect(disconnect).toHaveBeenCalledTimes(1)
  }
})

test('partition assignment crosses send boundaries and rejects already assigned input', async () => {
  const send = jest.fn(async () => {})
  const factory = partitionedProducer({ producer: () => ({ send }) }, 3)
  const producer = factory.producer()
  await producer.send({ topic: 't', messages: [{ value: 'a' }, { value: 'b' }] })
  await producer.send({ topic: 't', messages: [{ value: 'c' }, { value: 'd' }] })
  expect(send.mock.calls.flatMap(([r]) => r.messages.map((m) => m.partition))).toEqual([0, 1, 2, 0])
  expect(() => producer.send({ messages: [{ partition: 2 }] })).toThrow('already specifies')
  expect(() => partitionedProducer({}, 0)).toThrow('Invalid partition count')
})

test('the dedicated measurement refuses changed arguments and keeps inherited output and order', async () => {
  expect(() => validateArgs(['--partitions', '1000'])).not.toThrow()
  for (const args of [[], ['--partitions', '6'], ['--partitions', '1000', '--rss']])
    expect(() => validateArgs(args)).toThrow('requires exactly')
  const events = []
  const kafka = {
    producer: () => ({ connect: async () => {}, disconnect: async () => {}, send: async () => {} }),
  }
  const throughput = {
    createTopic: async (client) => {
      expect(client).toBe(kafka)
      events.push('create')
    },
    produceCorpus: async (client) => {
      expect(client).not.toBe(kafka)
      events.push('produce')
    },
    consumeOnce: async (client, n) => {
      expect(client).toBe(kafka)
      events.push(`consume${n}`)
      return { deliveredMessages: 200000, messagesPerSecond: 7 }
    },
    deleteTopic: async (client) => {
      expect(client).toBe(kafka)
      events.push('delete')
    },
  }
  const write = jest.fn()
  await run({
    kafka,
    throughput,
    collect: async () => {
      events.push('gc')
      return 123
    },
    write,
  })
  expect(events).toEqual(['create', 'produce', 'consume0', 'consume1', 'gc', 'delete'])
  expect(JSON.parse(write.mock.calls[0][0])).toEqual({
    messages: 200000,
    size: 200,
    partitions: 1000,
    handler: 'eachBatch',
    subscribeChannels: false,
    deliveredMessages: 200000,
    messagesPerSecond: 7,
    heapRetainedBytes: 123,
  })
  throughput.produceCorpus = async () => {
    throw new Error('send failed')
  }
  await expect(run({ kafka, throughput, collect: async () => 0, write })).rejects.toThrow(
    'send failed'
  )
  expect(events.at(-1)).toBe('delete')
})
