/**
 * Worker thread of `mutantEnvironment.js` that bounds the resident memory of a mutation run. Past `limit`
 * bytes it writes `{ nonce, memoryExceeded: <bytes> }` to `file` as the event record and kills the run.
 * On a message, sent at teardown, it kills the run's detached process groups and ends.
 *
 * The run is the Jest process, its process group, their live descendants, and every detached process
 * group seen among those in an earlier sample, also after the parent that linked it to the run has
 * exited. The runner starts each run in a process group of its own, so nothing else is killed.
 *
 * Not covered: a daemon that forks twice and whose parent exits before the first sample that could see
 * it. Nothing then links it to the run, and POSIX offers no way to find it without cgroups. Nor are
 * detached groups killed when Jest itself crashes or is killed, since this thread ends with it.
 *
 * It is a thread because a runaway loop starves the event loop, and it reads resident memory because a
 * V8 heap limit does not count Buffers. Its own process, the usual offender, is read often; the others
 * need a `ps`, so less often. Pages that processes share are counted in each of them.
 */
const { spawnSync } = require('child_process')
const fs = require('fs')
const { parentPort, workerData } = require('worker_threads')

const SELF_EVERY_MS = 50
const RUN_EVERY_MS = 200
const { file, nonce, limit } = workerData

/** The process groups of the latest sample other than the run's own. */
const detachedGroups = new Set()

/**
 * @returns {{ pid: number, ppid: number, pgid: number, rss: number }[]} the run's processes, `rss` in bytes
 * @throws {Error} when the processes cannot be listed, which makes the run invalid
 */
const processesOfRun = () => {
  const ps = spawnSync('ps', ['-A', '-o', 'pid=,ppid=,pgid=,rss='], { encoding: 'utf8' })
  if (ps.status !== 0) throw new Error(`cannot list the run's processes: ${ps.error || ps.stderr}`)
  const all = ps.stdout
    .trim()
    .split('\n')
    .map((line) => {
      const [pid, ppid, pgid, kib] = line.trim().split(/\s+/).map(Number)
      return { pid, ppid, pgid, rss: kib * 1024 }
    })
  const { pgid } = all.find(({ pid }) => pid === process.pid)
  const run = new Set(all.filter((p) => p.pgid === pgid || detachedGroups.has(p.pgid)))
  const pids = new Set([...run].map(({ pid }) => pid))
  // A set visits what is added to it on the way, so this reaches descendants of every depth.
  for (const parent of run)
    for (const p of all)
      if (p.ppid === parent.pid && !pids.has(p.pid)) {
        pids.add(p.pid)
        run.add(p)
      }
  // Only groups that are alive now: the id of one that has ended can be given to a foreign process.
  detachedGroups.clear()
  for (const p of run) if (p.pgid !== pgid) detachedGroups.add(p.pgid)
  return [...run]
}

/** Kills the detached groups of the latest sample, which never include the run's own group. */
const killDetachedGroups = () => {
  for (const group of detachedGroups)
    try {
      process.kill(-group, 'SIGKILL')
    } catch {} // it has ended
}

const stop = (memoryExceeded, processes) => {
  try {
    fs.writeFileSync(file, JSON.stringify({ nonce, memoryExceeded }))
  } finally {
    killDetachedGroups()
    const { pgid } = processes.find(({ pid }) => pid === process.pid)
    process.kill(-pgid, 'SIGKILL') // this process included
  }
}

// The environment's teardown: the runner kills the run's own group, but does not know the detached ones.
parentPort.once('message', () => {
  processesOfRun()
  killDetachedGroups()
  process.exit() // ends this thread only
})

setInterval(() => {
  const own = process.memoryUsage.rss()
  if (own > limit) stop(own, processesOfRun())
}, SELF_EVERY_MS)

setInterval(() => {
  const processes = processesOfRun()
  const total = processes.reduce((sum, { rss }) => sum + rss, 0)
  if (total > limit) stop(total, processes)
}, RUN_EVERY_MS)
