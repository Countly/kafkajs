/** The 1000-partition throughput row, with only its untimed producer factory wrapped. */
const { partitionedProducer } = require('./consumeCoverage')

/** Preserve the inherited driver's post-consumer double-GC retained-heap measurement. */
const retainedHeap = async () => {
  if (typeof global.gc !== 'function') return undefined
  global.gc()
  await new Promise((resolve) => setTimeout(resolve, 100))
  global.gc()
  return process.memoryUsage().heapUsed
}

/** Reject options which would make this wrapper's declared corpus or handler inaccurate. */
const validateArgs = (args) => {
  if (args.length !== 2 || args[0] !== '--partitions' || args[1] !== '1000') {
    throw new Error('consumePartitioned requires exactly --partitions 1000')
  }
}

/** Uses the inherited corpus and consume loops; only setup production is partitioned. */
const run = async ({ kafka, throughput, collect = retainedHeap, write = console.log }) => {
  try {
    await throughput.createTopic(kafka)
    await throughput.produceCorpus(partitionedProducer(kafka, 1000))
    await throughput.consumeOnce(kafka, 0)
    const measured = await throughput.consumeOnce(kafka, 1)
    const heapRetainedBytes = await collect()
    write(
      JSON.stringify({
        messages: 200000,
        size: 200,
        partitions: 1000,
        handler: 'eachBatch',
        subscribeChannels: false,
        ...measured,
        ...(heapRetainedBytes !== undefined && { heapRetainedBytes }),
      })
    )
  } finally {
    await throughput.deleteTopic(kafka)
  }
}

const main = async (args = process.argv.slice(2)) => {
  validateArgs(args)
  const { Kafka, logLevel } = require('../../index')
  const throughput = require('./consumeThroughput')
  const kafka = new Kafka({
    clientId: 'bench-consume',
    brokers: ['localhost:9092', 'localhost:9095', 'localhost:9098'],
    logLevel: logLevel.NOTHING,
  })
  await run({ kafka, throughput })
}

module.exports = { validateArgs, retainedHeap, run }

if (require.main === module) {
  main().catch((error) => {
    console.error(error)
    process.exit(1)
  })
}
