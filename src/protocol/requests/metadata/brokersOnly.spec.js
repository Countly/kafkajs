const { versions, protocol } = require('./index')

/**
 * @param {string} version
 * @param {object} options request options
 * @returns {Promise<Buffer>} the encoded request body
 */
const body = async (version, options) =>
  (await protocol({ version })(options).request.encode()).buffer

const FROM_V1 = versions.filter((version) => Number(version) >= 1)

describe('Protocol > Requests > Metadata > a request for brokers only', () => {
  test('every version from v1 offers it', () => {
    expect(FROM_V1).toEqual(['1', '2', '3', '4', '5', '6', '7', '8', '9', '10', '11', '12', '13'])
  })

  test.each(FROM_V1)(
    'at v%s, writes the empty topic array where a request for every topic writes the null one',
    async (version) => {
      const brokersOnly = await body(version, { topics: [], brokersOnly: true })
      const everyTopic = await body(version, { topics: [] })
      const flexible = Number(version) >= 9
      if (flexible) {
        expect(brokersOnly[0]).toBe(1)
        expect(everyTopic[0]).toBe(0)
      } else {
        expect(brokersOnly.readInt32BE(0)).toBe(0)
        expect(everyTopic.readInt32BE(0)).toBe(-1)
      }
      const head = flexible ? 1 : 4
      expect(brokersOnly.subarray(head)).toEqual(everyTopic.subarray(head))
    }
  )
})
