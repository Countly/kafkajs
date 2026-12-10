const {
  setConstructedCategory,
  constructedClassificationOf,
  setDiagnosticMetadata,
  diagnosticMetadataOf,
} = require('./errorMetadata')

describe('errorMetadata', () => {
  test.each([null, undefined, 'text', 7, true])(
    'reads no classification or diagnostic metadata from %p',
    (value) => {
      expect(constructedClassificationOf(value)).toBeUndefined()
      expect(diagnosticMetadataOf(value)).toBeUndefined()
    }
  )

  test('records a category, keeps earlier flags when it is restamped, and adds new ones', () => {
    const error = new Error('x')

    setConstructedCategory(error, 'first', { retriesExceeded: true })
    setConstructedCategory(error, 'second', { categoryClass: true })

    expect(error.category).toBe('second')
    expect(constructedClassificationOf(error)).toEqual({
      category: 'second',
      retriesExceeded: true,
      categoryClass: true,
    })
  })

  test('records a category without flags', () => {
    const error = new Error('x')

    setConstructedCategory(error, 'plain')

    expect(constructedClassificationOf(error)).toEqual({ category: 'plain' })
  })

  test('records only the code of diagnostic metadata and returns the error', () => {
    const error = new Error('x')

    expect(setDiagnosticMetadata(error, { code: 5, extra: 'ignored' })).toBe(error)

    expect(diagnosticMetadataOf(error)).toEqual({ code: 5 })
    expect(diagnosticMetadataOf(new Error('other'))).toBeUndefined()
  })
})
