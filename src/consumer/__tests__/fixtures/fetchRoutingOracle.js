/** The long poll of the move and controller cases, long enough to be outstanding at a move. */
const MOVE_WAIT_MS = 5000
/** One round trip and the round that follows it, ms: the allowance of the idle and busy bounds. */
const ROUND_ALLOWANCE_MS = 1000
/** The longest wait for a returned broker after two were gone at once: far under `metadataMaxAge`. */
const PAIR_RETURN_MS = 60000

/**
 * How the broker of an unhinted move goes down. A clean stop runs a controlled shutdown that moves
 * the leaders first, so for about two seconds the old leader still answers and names the new one;
 * only a kill leaves the client without a hint.
 */
const UNHINTED_OUTAGE = 'kill'

/**
 * @param {object} measured what `Episode#measure` returned
 * @returns {string[]} how the move breaks its bound; empty when it meets it. A busy move needs a
 *   long poll written at or before the loss of the old leader and answered after it; none fails
 *   the arm. The loss, not the route, is the anchor because a client that lost a leader without a
 *   hint refreshes its metadata only once the fetch round it is in has ended, so the route comes
 *   at or after the poll's end by design. The route may meet a later poll; the wait after that
 *   poll is counted from the later of its end and the route, so the cluster's own election time
 *   is not charged to the client.
 *
 *   The bounds are strict for every move, whether or not the consumer's node set changed around
 *   it: a node-set change or a fetcher recreation earns no allowance. Those are diagnostics only.
 */
const moveProblems = (measured) => {
  const { kind, hinted, newNode, errorAt, routeAt, nextAt, priorFetches, hint, anyHint } = measured
  const { lossPollWriteAt, lossPollDoneAt, pollWriteAt, pollDoneAt } = measured
  const problems = []
  if (hinted && hint?.leaderId !== newNode) problems.push('the old leader named no new leader')
  if (!hinted && anyHint) problems.push('a hint was present')
  if (!hinted && !measured.refreshed) problems.push('no metadata refresh before the route')
  if (kind === 'idle') {
    if (priorFetches !== 0) problems.push('the new node had a Fetch before the move')
    if (nextAt - routeAt > ROUND_ALLOWANCE_MS)
      problems.push('the idle route took longer than a round')
  } else {
    if (lossPollWriteAt == null || lossPollDoneAt == null) {
      problems.push('the new node had no long poll outstanding')
    } else if (!(lossPollWriteAt <= errorAt && errorAt < lossPollDoneAt)) {
      problems.push('the long poll was not outstanding at the loss')
    }
    if (pollWriteAt == null || pollDoneAt == null) {
      problems.push('the new node had no long poll outstanding')
    } else {
      if (pollWriteAt > routeAt) problems.push('the long poll was written after the route')
      if (nextAt < pollDoneAt) problems.push('the route started before the long poll ended')
      if (nextAt - Math.max(pollDoneAt, routeAt) > ROUND_ALLOWANCE_MS)
        problems.push('the route waited after the long poll')
    }
    if (nextAt - routeAt > MOVE_WAIT_MS + ROUND_ALLOWANCE_MS) {
      problems.push('the busy route took longer than the wait and a round')
    }
  }
  return problems
}

/**
 * @param {Array<{ at: number }>} fetches the Fetches one node wrote, oldest first
 * @param {number} routeAt when the new leader was routed
 * @returns {object|undefined} the poll the route met: a node has one Fetch in flight, so it is the
 *   one written last at or before the route. The one outstanding at the loss may have ended and
 *   been replaced before the route, and only the later one bounds the route's start.
 */
const pollAtRoute = (fetches, routeAt) => fetches.filter(({ at }) => at <= routeAt).at(-1)

/** The bound of a return: a fetcher starts with the next round of any fetcher, so after one long poll. */
const RETURN_MS = MOVE_WAIT_MS + ROUND_ALLOWANCE_MS

/**
 * Finds the brokers that left the member's metadata and came back, each as the leader of a topic
 * that only it holds, and when the member asked each for that topic again. A return counts from the
 * Metadata answer that names the broker again. A read before that answer does not shorten the wait: a
 * broker that was fenced and not stopped can still answer for a moment after it left. Such a read
 * shows the return only when no later Fetch could: no Metadata answer named the broker again, or the
 * return or the case ended before the bound had passed.
 * @param {object} seen
 * @param {number[]} seen.nodes the nodes that lead a topic of their own
 * @param {Array<{ at: number, leading: number[] }>} seen.answers the Metadata answers, oldest first,
 *   each with the nodes it named as the leader of their own topic
 * @param {Array<{ at: number, node: number, read?: boolean }>} seen.fetches the Fetches that asked a
 *   node for its own topic, oldest first; `read` says whether the node answered without an error, and
 *   is left out when it did not answer
 * @param {number} [seen.until] when the member was stopped
 * @returns {Array<{ node: number, knownAt: number, nextAt: number|null }>} in order of return. A
 *   return that ended again before the bound had passed proves nothing and is left out
 */
const brokerReturns = ({ nodes, answers, fetches, until = Infinity }) =>
  nodes.flatMap((node) => {
    const own = fetches.filter((fetch) => fetch.node === node)
    const returns = []
    let goneAt = null
    for (const [i, { at, leading }] of [...answers, { at: Infinity, leading: nodes }].entries()) {
      if (!leading.includes(node)) {
        goneAt = at
        continue
      }
      if (goneAt === null) continue
      const away = own.filter((fetch) => fetch.at >= goneAt && fetch.at < at)
      const early = away.slice(away.findLastIndex(({ read }) => read === false) + 1)
      const readAt = early.find(({ read }) => read)?.at
      goneAt = null
      const knownAt = at === Infinity ? readAt : at
      if (knownAt === undefined) continue
      const nextAt = own.find((f) => (at === Infinity ? f.at > knownAt : f.at >= at))?.at ?? null
      const left = answers.slice(i).find((answer) => !answer.leading.includes(node))?.at ?? until
      if ((nextAt !== null && nextAt <= left) || left - knownAt > RETURN_MS) {
        returns.push({ node, knownAt, nextAt })
      } else if (readAt !== undefined) {
        returns.push({ node, knownAt: readAt, nextAt: readAt })
      }
    }
    return returns
  })

/**
 * @param {object} seen as `brokerReturns`
 * @returns {number[]} the nodes that some answer no longer named as the leader of their own topic
 */
const brokersLost = ({ nodes, answers }) =>
  nodes.filter((node) => answers.some(({ leading }) => !leading.includes(node)))

/**
 * @param {Array<{ node: number, knownAt: number, nextAt: number|null }>} returns as `brokerReturns`
 * @param {number} killed the node that was taken down
 * @param {number[]} lost as `brokersLost`
 * @returns {string[]} how the returns break the bound; empty when they meet it. A fetcher of a
 *   returned broker starts with the next round of any fetcher, so it may wait for one long poll.
 *   When the member lost a second broker with the killed one, its metadata refresh can wait for the
 *   missing leaders first, so only `PAIR_RETURN_MS` bounds the return.
 */
const returnProblems = (returns, killed, lost) => {
  const limit = lost.some((node) => node !== killed) ? PAIR_RETURN_MS : RETURN_MS
  const problems = returns
    .filter(({ knownAt, nextAt }) => nextAt === null || nextAt - knownAt > limit)
    .map(({ node }) => `broker ${node} was not read within ${limit} ms of its return`)
  if (!returns.some(({ node }) => node === killed))
    problems.push('the killed broker never returned')
  return problems
}

/**
 * Reads through DescribeTopicPartitions: a plain `fetchTopicMetadata` waits for a missing leader
 * and rejects with `KafkaJSTimeout` after 10 s, so it can never report one.
 * @param {{ fetchTopicMetadata: Function }} admin a connected admin client
 * @param {string} topic a topic of one partition
 * @returns {Promise<number>} the leader of its partition 0, -1 when it has none
 */
const partitionLeader = async (admin, topic) => {
  const { topics } = await admin.fetchTopicMetadata({
    topics: [topic],
    useDescribeTopicPartitions: true,
  })
  return topics[0].partitions[0].leader
}

/**
 * @param {{ topic: string, partition: number, value: string }} record
 * @returns {string} the identity of a record: where it is and what it says
 */
const identity = ({ topic, partition, value }) => `${topic}|${partition}|${value}`

/**
 * @param {object} evidence the sibling case's facts
 * @param {Array<{ topic: string, partition: number, value: string }>} evidence.outage the healthy
 *   records sent while the stopped partition had no leader
 * @param {Array<{ topic: string, partition: number, value: string, at: number }>} evidence.handled
 * @param {{ leaderlessAt: number, tRestored: number }} evidence.window from when the partition was
 *   seen without a leader to when the stopped broker was back and in sync. It starts at that
 *   observation, not when the stop command returned: a stop takes seconds and the leader is gone
 *   within its first moments.
 * @param {{ joins: number, rebalances: number, crashes: number }} evidence.events the membership
 *   events of the stable window
 * @returns {string[]} how the evidence breaks the case's oracle; empty when it meets it
 */
const siblingProblems = ({ outage, handled, window, events }) => {
  const problems = []
  for (const record of outage) {
    const first = handled.find((h) => identity(h) === identity(record))
    if (!first || first.at < window.leaderlessAt || first.at > window.tRestored) {
      problems.push(`${identity(record)} was not handled while the sibling had no leader`)
    }
  }
  for (const [name, count] of Object.entries(events)) {
    if (count !== 0) problems.push(`${count} ${name} in the stable window`)
  }
  return problems
}

module.exports = {
  MOVE_WAIT_MS,
  PAIR_RETURN_MS,
  ROUND_ALLOWANCE_MS,
  UNHINTED_OUTAGE,
  brokerReturns,
  brokersLost,
  moveProblems,
  partitionLeader,
  pollAtRoute,
  returnProblems,
  siblingProblems,
}
