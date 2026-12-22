/**
 * Worker thread of `mutantEnvironment.js` that bounds the resident memory of a mutation run: the Jest
 * process together with every process of its group and every descendant, also one that left the group.
 * Past `limit` bytes it writes `{ nonce, memoryExceeded: <bytes> }` to `file` as the event record and
 * kills them all. The runner starts each run in a process group of its own, so nothing else is killed.
 *
 * It is a thread because a runaway loop starves the event loop, and it reads resident memory because a
 * V8 heap limit does not count Buffers. Its own process, the usual offender, is read often; the others
 * need a `ps`, so less often. Pages that processes share are counted in each of them.
 */
const { spawnSync } = require('child_process')
const fs = require('fs')
const { workerData } = require('worker_threads')

const SELF_EVERY_MS = 50
const RUN_EVERY_MS = 200
const { file, nonce, limit } = workerData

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
  const run = new Set(all.filter((p) => p.pgid === pgid || p.pid === process.pid))
  const pids = new Set([...run].map(({ pid }) => pid))
  // A set visits what is added to it on the way, so this reaches descendants of every depth.
  for (const parent of run)
    for (const p of all)
      if (p.ppid === parent.pid && !pids.has(p.pid)) {
        pids.add(p.pid)
        run.add(p)
      }
  return [...run]
}

const stop = (memoryExceeded, processes) => {
  try {
    fs.writeFileSync(file, JSON.stringify({ nonce, memoryExceeded }))
  } finally {
    const { pgid } = processes.find(({ pid }) => pid === process.pid)
    for (const p of processes) {
      if (p.pgid === pgid) continue
      try {
        process.kill(p.pid, 'SIGKILL')
      } catch {} // it has ended
    }
    process.kill(-pgid, 'SIGKILL') // this process included
  }
}

setInterval(() => {
  const own = process.memoryUsage.rss()
  if (own > limit) stop(own, processesOfRun())
}, SELF_EVERY_MS)

setInterval(() => {
  const processes = processesOfRun()
  const total = processes.reduce((sum, { rss }) => sum + rss, 0)
  if (total > limit) stop(total, processes)
}, RUN_EVERY_MS)
