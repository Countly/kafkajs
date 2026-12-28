const { sectionFor } = require('../notes')

describe('release notes', () => {
  test('selects only the exact version and preserves nested headings', () => {
    const wanted = '## 3.1.0 — today\r\n\r\n### Fixed\r\n\r\n- Fix'
    const log = `# Changes\n## 3.1.0-rc.1\nCandidate\n${wanted}\r\n\r\n## 3.1.00\nOther`
    expect(sectionFor(log, '3.1.0')).toBe(wanted)
    expect(sectionFor(log, '3.1.0-rc.1')).toBe('## 3.1.0-rc.1\nCandidate')
    expect(sectionFor(log, '3.1.00')).toBe('## 3.1.00\nOther')
  })

  test('rejects missing empty and duplicate sections', () => {
    for (const log of [
      '## 3.1.01\nOther',
      '## 3.1.0\n\n## Next\nBody',
      '## 3.1.0\na\n## 3.1.0\nb',
    ]) {
      expect(() => sectionFor(log, '3.1.0')).toThrow(/one nonempty/)
    }
  })
})
