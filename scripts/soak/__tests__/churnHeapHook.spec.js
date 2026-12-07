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
    return { written, snapshots, files, heap }
  }

  test('snapshots after each quiet-point line of the producer-churn evidence, numbered in order', () => {
    const { written, snapshots, files, heap } = build()
    install({ dir: '/out/heap', files, heap })
    const evidence = '/tree/.tmp/e2e/producer-churn.jsonl'
    files.appendFileSync(evidence, line({ kind: 'baseline' }))
    files.appendFileSync(evidence, line({ kind: 'sample', phase: 'steady' }))
    files.appendFileSync(evidence, line({ kind: 'phase-end', phase: 'steady' }))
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
  })

  test('ignores quiet-point lines of other evidence files and restores the original write', () => {
    const { written, snapshots, files, heap } = build()
    const original = files.appendFileSync
    const restore = install({ dir: '/out/heap', files, heap })
    files.appendFileSync('/tree/.tmp/e2e/consumer-churn.jsonl', line({ kind: 'phase-end' }))
    restore()

    expect(written).toHaveLength(1)
    expect(snapshots).toEqual([])
    expect(files.appendFileSync).toBe(original)
  })
})
