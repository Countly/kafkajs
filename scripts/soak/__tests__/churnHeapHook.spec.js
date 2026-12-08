const { install } = require('../churnHeapHook')

const line = (record) => `${JSON.stringify(record)}\n`

describe('producer-churn heap snapshot hook', () => {
  const build = () => {
    const written = []
    const snapshots = []
    const files = {
      appendFileSync: (file, data) => written.push([file, data]),
      mkdirSync: jest.fn(),
    }
    const heap = { writeHeapSnapshot: (file) => snapshots.push(file) && file }
    const deferred = []
    const later = (callback) => deferred.push(callback)
    return { written, snapshots, files, heap, deferred, later }
  }

  test('snapshots after each quiet-point line of the producer-churn evidence, numbered in order, and again later', () => {
    const { written, snapshots, files, heap, deferred, later } = build()
    const order = []
    const gc = () => order.push('gc')
    let used = 1000
    const usedHeap = () => order.push('read') && (used += 1)
    install({ dir: '/out/heap', files, heap, later, gc, usedHeap })
    const evidence = '/tree/.tmp/e2e/producer-churn.jsonl'
    files.appendFileSync(evidence, line({ kind: 'baseline', snapshot: { heapUsed: 100 } }))
    files.appendFileSync(evidence, line({ kind: 'sample', phase: 'steady' }))
    files.appendFileSync(
      evidence,
      line({ kind: 'phase-end', phase: 'steady', snapshot: { heapUsed: 300 } })
    )
    files.appendFileSync(evidence, line({ kind: 'verdict' }))
    files.appendFileSync(evidence, line({ kind: 'teardown' }))

    expect(written.map(([, data]) => JSON.parse(data).kind)).toEqual([
      'baseline',
      'sample',
      'phase-end',
      'verdict',
      'teardown',
    ])
    expect(snapshots).toEqual([
      '/out/heap/p00.h00.heapsnapshot',
      '/out/heap/p00.h01.heapsnapshot',
      '/out/heap/p00.h02.heapsnapshot',
    ])
    expect(files.mkdirSync).toHaveBeenCalledWith('/out/heap', { recursive: true })
    expect(order).toEqual([])
    for (const callback of deferred) callback()
    expect(snapshots.slice(3)).toEqual([
      '/out/heap/p01.h00.heapsnapshot',
      '/out/heap/p01.h01.heapsnapshot',
      '/out/heap/p01.h02.heapsnapshot',
    ])
    expect(order).toEqual(['gc', 'gc', 'read', 'gc', 'gc', 'read', 'gc', 'gc', 'read'])
    expect(written.slice(5).map(([file, data]) => [file, JSON.parse(data)])).toEqual([
      ['/out/heap/readings.jsonl', { boundary: 'h00', lane: 100, freshTask: 1001 }],
      ['/out/heap/readings.jsonl', { boundary: 'h01', lane: 300, freshTask: 1002 }],
      ['/out/heap/readings.jsonl', { boundary: 'h02', lane: null, freshTask: 1003 }],
    ])
  })

  test('records a null fresh-task reading when no collection function is exposed', () => {
    const { written, files, heap, deferred, later } = build()
    install({ dir: '/out/heap', files, heap, later, gc: null })
    const teardown = line({ kind: 'teardown', snapshot: { heapUsed: 7 } })
    files.appendFileSync('/x/producer-churn.jsonl', teardown)
    for (const callback of deferred) callback()
    expect(JSON.parse(written[1][1])).toEqual({ boundary: 'h00', lane: 7, freshTask: null })
  })

  test('ignores quiet-point lines of other evidence files and restores the original write', () => {
    const { written, snapshots, files, heap, deferred, later } = build()
    const original = files.appendFileSync
    const restore = install({ dir: '/out/heap', files, heap, later })
    files.appendFileSync('/tree/.tmp/e2e/consumer-churn.jsonl', line({ kind: 'phase-end' }))
    restore()

    expect(written).toHaveLength(1)
    expect([snapshots, deferred]).toEqual([[], []])
    expect(files.appendFileSync).toBe(original)
  })
})
