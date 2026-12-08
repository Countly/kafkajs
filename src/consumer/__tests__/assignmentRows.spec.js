const Encoder = require('../../protocol/encoder')
const { MemberAssignment } = require('../assignerProtocol')
const {
  readAssignmentRows,
  readSyncAssignment,
  unionRows,
  decodeApplied,
} = require('../assignmentRows')
const encodeRows = require('./fixtures/encodeRows')

const TOPIC = 'topic-a'
const CONTEXT = { groupId: 'g', memberId: 'm-1', generationId: 7, groupProtocol: 'MyAssigner' }

/**
 * Assignment bytes written row by row, so a row can repeat a topic, name none, or carry the null
 * partition list.
 * @param {{ topic: string|null, partitions: number[]|null }[]} rows
 * @returns {Buffer}
 */
const rowsOf = (rows) =>
  new Encoder()
    .writeInt16(1)
    .writeArray(
      rows.map(({ topic, partitions }) =>
        partitions === null
          ? new Encoder().writeString(topic).writeInt32(-1)
          : new Encoder().writeString(topic).writeArray(partitions)
      )
    )
    .writeBytes(Buffer.alloc(0)).buffer

/**
 * @param {Buffer|null} bytes
 * @param {string} [subject]
 * @returns {Error|undefined} what `readSyncAssignment` threw
 */
const refusalOf = (bytes, subject) => {
  try {
    readSyncAssignment(bytes, subject)
  } catch (error) {
    return error
  }
  return undefined
}

describe('Consumer > assignmentRows readSyncAssignment non-decoder failures', () => {
  test('an error that is not a decoder truncation reaches the caller unchanged', () => {
    const failure = new RangeError('buffer read failed')
    const bytes = Buffer.from([0, 1, 0, 0, 0, 0])
    bytes.readInt32BE = () => {
      throw failure
    }

    expect(refusalOf(bytes)).toBe(failure)
  })
})

describe('Consumer > assignmentRows decodeApplied', () => {
  let logger

  beforeEach(() => {
    logger = { warn: jest.fn() }
  })

  test('keeps the first occurrence of a partition, in received order, for each topic', () => {
    const bytes = encodeRows(
      [
        { topic: 'a', partitions: [2, 0, 2] },
        { topic: 'b', partitions: [1, 1, 0] },
      ],
      Buffer.from('user')
    )

    expect(decodeApplied(bytes, logger, CONTEXT)).toEqual({
      assignment: { a: [2, 0], b: [1, 0] },
      userData: Buffer.from('user'),
    })
  })

  test('gives a topic named in two rows the partitions of both rows, in row order', () => {
    const bytes = encodeRows([
      { topic: 'a', partitions: [0] },
      { topic: 'b', partitions: [5] },
      { topic: 'a', partitions: [3, 0] },
    ])

    expect(decodeApplied(bytes, logger, CONTEXT).assignment).toEqual({ a: [0, 3], b: [5] })
  })

  test('warns once, with the context, the repeated partitions and the repeated topics', () => {
    const bytes = encodeRows([
      { topic: 'a', partitions: [2, 0, 2] },
      { topic: 'b', partitions: [1, 1, 0] },
      { topic: 'c', partitions: [4] },
      { topic: 'c', partitions: [5] },
    ])

    decodeApplied(bytes, logger, CONTEXT)

    expect(logger.warn).toHaveBeenCalledTimes(1)
    expect(logger.warn).toHaveBeenCalledWith(expect.stringContaining('more than once'), {
      ...CONTEXT,
      repeatedPartitions: [
        { topic: 'a', partitions: [2] },
        { topic: 'b', partitions: [1] },
      ],
      repeatedTopics: ['c'],
    })
  })

  test('warns once and reports each repeated partition once when a partition repeats more than twice', () => {
    const bytes = encodeRows([{ topic: 'a', partitions: [2, 0, 2, 2, 1, 0, 0] }])

    expect(decodeApplied(bytes, logger, CONTEXT).assignment).toEqual({ a: [2, 0, 1] })
    expect(logger.warn).toHaveBeenCalledTimes(1)
    expect(logger.warn).toHaveBeenCalledWith(expect.stringContaining('more than once'), {
      ...CONTEXT,
      repeatedPartitions: [{ topic: 'a', partitions: [2, 0] }],
      repeatedTopics: [],
    })
  })

  test('handles repeated __proto__, constructor and toString topics as own data properties', () => {
    const bytes = encodeRows([
      { topic: '__proto__', partitions: [1] },
      { topic: 'constructor', partitions: [0] },
      { topic: 'toString', partitions: [2] },
      { topic: '__proto__', partitions: [1, 3] },
      { topic: 'constructor', partitions: [4] },
      { topic: 'toString', partitions: [2] },
    ])

    const { assignment } = decodeApplied(bytes, logger, CONTEXT)

    expect(Object.getPrototypeOf(assignment)).toBe(Object.prototype)
    for (const topic of ['__proto__', 'constructor', 'toString']) {
      expect(Object.prototype.hasOwnProperty.call(assignment, topic)).toBe(true)
    }
    expect(Object.getOwnPropertyDescriptor(assignment, '__proto__').value).toEqual([1, 3])
    expect(assignment.constructor).toEqual([0, 4])
    expect(assignment.toString).toEqual([2])
    expect(logger.warn).toHaveBeenCalledTimes(1)
    expect(logger.warn).toHaveBeenCalledWith(expect.stringContaining('more than once'), {
      ...CONTEXT,
      repeatedPartitions: [
        { topic: '__proto__', partitions: [1] },
        { topic: 'toString', partitions: [2] },
      ],
      repeatedTopics: ['__proto__', 'constructor', 'toString'],
    })
  })

  test('returns what the wire codec decodes, and logs nothing, when no topic or partition repeats', () => {
    const bytes = MemberAssignment.encode({
      version: 1,
      assignment: { a: [2, 0, 1], b: [] },
      userData: Buffer.from('user'),
    })

    const decoded = MemberAssignment.decode(bytes)
    expect(decodeApplied(bytes, logger, CONTEXT)).toEqual({
      assignment: decoded.assignment,
      userData: decoded.userData,
    })
    expect(logger.warn).not.toHaveBeenCalled()
  })

  test('returns an empty assignment, and logs nothing, for a zero-byte buffer', () => {
    expect(decodeApplied(Buffer.alloc(0), logger, CONTEXT)).toEqual({
      assignment: {},
      userData: null,
    })
    expect(logger.warn).not.toHaveBeenCalled()
  })

  test('refuses malformed SyncGroup assignments as retriable MALFORMED_GROUP_ANSWER without warning', () => {
    const malformed = [
      null,
      Buffer.from([0]),
      Buffer.from('000100000001', 'hex'),
      Buffer.from('0001ffffffff00000000', 'hex'),
      rowsOf([{ topic: null, partitions: [0] }]),
      rowsOf([{ topic: '', partitions: [0] }]),
      rowsOf([{ topic: TOPIC, partitions: null }]),
      rowsOf([{ topic: TOPIC, partitions: [-1] }]),
    ]

    for (const bytes of malformed) {
      let caught
      try {
        decodeApplied(bytes, logger, CONTEXT)
      } catch (error) {
        caught = error
      }
      expect(caught).toMatchObject({ type: 'MALFORMED_GROUP_ANSWER', retriable: true })
    }
    expect(logger.warn).not.toHaveBeenCalled()
  })
})

describe('Consumer > assignmentRows', () => {
  describe('readAssignmentRows', () => {
    test('returns every row as written, repeated topics and null lists included', () => {
      const bytes = new Encoder()
        .writeInt16(3)
        .writeArray([
          new Encoder().writeString(TOPIC).writeArray([1]),
          new Encoder().writeString(TOPIC).writeInt32(-1),
          new Encoder().writeString(null).writeArray([0]),
        ])
        .writeBytes(Buffer.from('user')).buffer

      expect(readAssignmentRows(bytes)).toEqual({
        version: 3,
        topics: [
          { topic: TOPIC, partitions: [1] },
          { topic: TOPIC, partitions: null },
          { topic: null, partitions: [0] },
        ],
        userData: Buffer.from('user'),
      })
    })

    test('returns null topics for the null topic list, and null for a buffer shorter than its version', () => {
      expect(readAssignmentRows(Buffer.from('0001ffffffff00000000', 'hex'))).toEqual({
        version: 1,
        topics: null,
        userData: Buffer.alloc(0),
      })
      expect(readAssignmentRows(Buffer.from([0]))).toBe(null)
    })
  })

  describe('readSyncAssignment', () => {
    test.each([
      ['null bytes', null, 'SyncGroup response carries no assignment'],
      [
        'a one-byte assignment',
        Buffer.from([0]),
        'SyncGroup response carries an assignment shorter than its version',
      ],
      [
        'a null topic list',
        Buffer.from('0001ffffffff00000000', 'hex'),
        'SyncGroup response carries an assignment with a null topic list',
      ],
      [
        'a row with no topic',
        rowsOf([{ topic: null, partitions: [0] }]),
        'SyncGroup response carries an assignment row with no topic',
      ],
      [
        'a row with an empty topic',
        rowsOf([{ topic: '', partitions: [0] }]),
        'SyncGroup response carries an assignment row with no topic',
      ],
      [
        'partition -1',
        rowsOf([{ topic: TOPIC, partitions: [-1] }]),
        `SyncGroup response assigns partition -1 of topic ${TOPIC}`,
      ],
      [
        'a null partition list',
        rowsOf([{ topic: TOPIC, partitions: null }]),
        `SyncGroup response carries a null partition list for topic ${TOPIC}`,
      ],
    ])('refuses %s as a retriable MALFORMED_GROUP_ANSWER', (_, bytes, message) => {
      expect(refusalOf(bytes)).toMatchObject({
        type: 'MALFORMED_GROUP_ANSWER',
        retriable: true,
        message,
      })
    })

    test('refuses an assignment that ends inside its topic list, naming the decoder error', () => {
      const refusal = refusalOf(Buffer.from('000100000001', 'hex'))

      expect(refusal).toMatchObject({ type: 'MALFORMED_GROUP_ANSWER', retriable: true })
      expect(refusal.message).toMatch(/^SyncGroup response carries a truncated assignment: \S/)
    })

    test('names the subject it is given in the refusal', () => {
      expect(refusalOf(null, 'The assigner output for member-1')).toMatchObject({
        message: 'The assigner output for member-1 carries no assignment',
      })
    })

    test('reads zero bytes as nothing assigned', () => {
      expect(readSyncAssignment(Buffer.alloc(0))).toEqual({
        assignment: {},
        userData: null,
        repeatedTopics: [],
        repeated: [],
      })
    })

    test('keeps a row with an empty partition list as no partitions of that topic', () => {
      expect(
        readSyncAssignment(
          rowsOf([
            { topic: TOPIC, partitions: [] },
            { topic: 'topic-b', partitions: [1] },
          ])
        )
      ).toEqual({
        assignment: { [TOPIC]: [], 'topic-b': [1] },
        userData: Buffer.alloc(0),
        repeatedTopics: [],
        repeated: [],
      })
    })

    test('uses each partition once, in its first place, and returns the repeated topics and partitions', () => {
      expect(
        readSyncAssignment(
          rowsOf([
            { topic: TOPIC, partitions: [1, 0] },
            { topic: TOPIC, partitions: [0, 2] },
            { topic: 'topic-b', partitions: [3, 3] },
          ])
        )
      ).toEqual({
        assignment: { [TOPIC]: [1, 0, 2], 'topic-b': [3] },
        userData: Buffer.alloc(0),
        repeatedTopics: [TOPIC],
        repeated: [
          { topic: TOPIC, partition: 0 },
          { topic: 'topic-b', partition: 3 },
        ],
      })
    })

    test('reads an assignment of a later version with bytes after its user data from the fields this member reads', () => {
      const userData = Buffer.from('user-data')
      const bytes = Buffer.concat([
        MemberAssignment.encode({ version: 9, assignment: { [TOPIC]: [1] }, userData }),
        Buffer.from('0102', 'hex'),
      ])

      expect(readSyncAssignment(bytes)).toEqual({
        assignment: { [TOPIC]: [1] },
        userData,
        repeatedTopics: [],
        repeated: [],
      })
    })
  })

  describe('unionRows', () => {
    test('merges null-name rows with literal "null" topic rows in row order without erasing partitions', () => {
      const firstRow = [0]
      const thirdRow = [1]

      expect(
        unionRows([
          { topic: 'null', partitions: firstRow },
          { topic: null, partitions: [] },
          { topic: 'null', partitions: thirdRow },
        ])
      ).toEqual({ null: [0, 1] })
      expect(firstRow).toEqual([0])
      expect(thirdRow).toEqual([1])

      expect(
        unionRows([
          { topic: null, partitions: [0] },
          { topic: 'null', partitions: [1] },
        ])
      ).toEqual({ null: [0, 1] })

      expect(
        unionRows([
          { topic: 'null', partitions: [0] },
          { topic: null, partitions: [2] },
          { topic: 'null', partitions: [1] },
        ])
      ).toEqual({ null: [0, 2, 1] })

      expect(
        unionRows([
          { topic: 'null', partitions: [0] },
          { topic: null, partitions: [2] },
        ])
      ).toEqual({ null: [0, 2] })
    })

    test('keeps repeated __proto__, constructor and toString topics as own data properties', () => {
      const result = unionRows([
        { topic: '__proto__', partitions: [1] },
        { topic: 'constructor', partitions: [0] },
        { topic: 'toString', partitions: [2] },
        { topic: '__proto__', partitions: [1, 3] },
        { topic: 'constructor', partitions: [4] },
        { topic: 'toString', partitions: [2] },
      ])

      expect(Object.getPrototypeOf(result)).toBe(Object.prototype)
      for (const topic of ['__proto__', 'constructor', 'toString']) {
        expect(Object.prototype.hasOwnProperty.call(result, topic)).toBe(true)
      }
      expect(Object.getOwnPropertyDescriptor(result, '__proto__').value).toEqual([1, 1, 3])
      expect(result.constructor).toEqual([0, 4])
      expect(result.toString).toEqual([2, 2])
    })
  })
})
