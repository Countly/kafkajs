const { KafkaJSCommitFailedError } = require('../../errors')
const { ClassicFaultEpisode, batchAt } = require('./fixtures/classicFaultEpisode')
const { TOPIC } = require('./fixtures/fetchHarness')

const EPISODE_TIMEOUT_MS = 25000

/** A healthy classic episode whose heartbeat runs every 50 ms. */
const row = {
  api: 'Heartbeat',
  fault: 'none',
  step: 'healthy',
  expectedState: 'healthy',
  expectedWire: { afterLossOffsetCommits: 0, duplicateAssignments: 0 },
  maxRounds: 0,
  config: { groupProtocol: 'classic', retry: { retries: 6, initialRetryTime: 100, factor: 0 } },
}

describe.each([22, 25])(
  'Consumer > a heartbeat that learns code %i behind a held long poll',
  (code) => {
    it(
      'hands no handler or commit to the old membership and rejoins once the poll settles',
      async () => {
        const episode = new ClassicFaultEpisode(row)
        try {
          await episode.open()
          await episode.execute()
          const { schedule } = episode.cluster
          const poll = schedule.hold({ api: 'Fetch' })
          const held = await episode.drive(poll.arrived(), 'the held long poll')
          let learnedOrder = null
          schedule.once({ api: 'Heartbeat' }, () => {
            learnedOrder = episode.tick()
            return { errorCode: code }
          })
          await episode.until(() => learnedOrder !== null, 'the heartbeat to learn the loss')
          await episode.pass(200)

          const outcome = await episode.drive(
            episode.consumer.commitOffsets([{ topic: TOPIC, partition: 0, offset: '3' }]).then(
              () => null,
              (error) => error
            ),
            'the commit outcome'
          )
          const [{ partition, fetchOffset }] = held.fields.topics[0].partitions
          poll.release({
            partitions: [
              {
                partition,
                errorCode: 0,
                records: await batchAt(partition, Number(fetchOffset)),
                abortedTransactions: [],
              },
            ],
          })
          await episode.until(() => episode.joins.length >= 2, 'the rejoin to settle')
          const rejoinedOrder = episode.joins[1].order
          await episode.pass(200)

          expect(outcome === null || outcome instanceof KafkaJSCommitFailedError).toBe(true)
          const [, replacementSync] = episode.frames('SyncGroup')
          for (const frame of episode.frames('OffsetCommit'))
            expect(frame.seq).toBeGreaterThanOrEqual(replacementSync.seq)
          const late = episode.deliveries.filter(({ order }) => order > learnedOrder)
          expect(late.length).toBeGreaterThan(0)
          expect(late.every(({ order }) => order > rejoinedOrder)).toBe(true)
          expect(episode.deliveries.filter(({ id }) => id.endsWith(`-${fetchOffset}`))).toEqual([])
          expect(episode.overlaps).toBe(0)
        } finally {
          await episode.close()
        }
      },
      EPISODE_TIMEOUT_MS
    )
  }
)
