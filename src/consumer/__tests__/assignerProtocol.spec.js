const Encoder = require('../../protocol/encoder')
const { KafkaJSPartialMessageError } = require('../../errors')
const { MemberMetadata, MemberAssignment } = require('../assignerProtocol')
const encodeRows = require('./fixtures/encodeRows')

const FIXTURE_ROUND_ROBIN_METADATA = Buffer.from(
  require('./fixtures/roundRobinAssigner/memberMetadata.json')
)
const FIXTURE_ROUND_ROBIN_ASSIGNER = Buffer.from(
  require('./fixtures/roundRobinAssigner/memberAssignment.json')
)

describe('Consumer > assignerProtocol', () => {
  describe('MemberMetadata', () => {
    test('encode', () => {
      const buffer = MemberMetadata.encode({
        version: 1,
        topics: ['topic-test'],
      })

      // v1 now writes the OwnedPartitions group the version declares; the fixture is the v0
      // prefix, which is byte-identical, plus that group's empty INT32.
      expect(buffer).toEqual(
        Buffer.concat([FIXTURE_ROUND_ROBIN_METADATA, Buffer.from([0, 0, 0, 0])])
      )
    })

    test('decode', () => {
      expect(MemberMetadata.decode(FIXTURE_ROUND_ROBIN_METADATA)).toEqual({
        version: 1,
        topics: ['topic-test'],
        userData: Buffer.alloc(0),
      })
    })
  })

  describe('MemberAssignment', () => {
    test('encode', () => {
      const buffer = MemberAssignment.encode({
        version: 1,
        assignment: { 'topic-test': [2, 5, 4, 1, 3, 0] },
      })

      expect(buffer).toEqual(FIXTURE_ROUND_ROBIN_ASSIGNER)
    })

    test('decode', () => {
      expect(MemberAssignment.decode(FIXTURE_ROUND_ROBIN_ASSIGNER)).toEqual({
        version: 1,
        assignment: { 'topic-test': [2, 5, 4, 1, 3, 0] },
        userData: Buffer.alloc(0),
      })
    })

    test('decode empty assignment', () => {
      expect(MemberAssignment.decode(Buffer.from([]))).toBe(null)
    })
    test('decode gives a topic named in two rows the partitions of both rows, repeats kept', () => {
      const buffer = encodeRows(
        [
          { topic: 'a', partitions: [0, 3] },
          { topic: 'b', partitions: [5] },
          { topic: 'a', partitions: [3, 1] },
        ],
        Buffer.from('user')
      )

      const decoded = MemberAssignment.decode(buffer)

      expect(decoded).toEqual({
        version: 0,
        assignment: { a: [0, 3, 3, 1], b: [5] },
        userData: Buffer.from('user'),
      })
      expect(Object.keys(decoded.assignment)).toEqual(['a', 'b'])
    })

    test('decode keeps a partition named twice in one row, as encode writes it', () => {
      const buffer = MemberAssignment.encode({ version: 1, assignment: { a: [1, 1, 0] } })

      expect(MemberAssignment.decode(buffer).assignment).toEqual({ a: [1, 1, 0] })
    })

    test('decode keeps its output for a null topic list and a one-byte buffer', () => {
      const nullTopics = new Encoder().writeInt16(1).writeInt32(-1).writeBytes(null).buffer

      expect(MemberAssignment.decode(nullTopics)).toEqual({
        version: 1,
        assignment: {},
        userData: null,
      })
      expect(MemberAssignment.decode(Buffer.from([0]))).toBe(null)
    })

    test('decode keeps reading a null partition list as no partitions', () => {
      const nullPartitions = new Encoder()
        .writeInt16(1)
        .writeArray([new Encoder().writeString('topic-test').writeInt32(-1)])
        .writeBytes(Buffer.alloc(0)).buffer

      expect(MemberAssignment.decode(nullPartitions)).toEqual({
        version: 1,
        assignment: { 'topic-test': [] },
        userData: Buffer.alloc(0),
      })
    })

    test('decode still throws KafkaJSPartialMessageError for an assignment that ends inside its topic list', () => {
      expect(() => MemberAssignment.decode(Buffer.from('000100000001', 'hex'))).toThrow(
        KafkaJSPartialMessageError
      )
    })

    test('decode merges null-name rows with literal "null" topic rows in row order without erasing partitions', () => {
      const nullAfterLiteral = encodeRows([
        { topic: 'null', partitions: [0] },
        { topic: null, partitions: [] },
        { topic: 'null', partitions: [1] },
      ])
      const nullFirst = encodeRows([
        { topic: null, partitions: [0] },
        { topic: 'null', partitions: [1] },
      ])
      const nullBetween = encodeRows([
        { topic: 'null', partitions: [0] },
        { topic: null, partitions: [2] },
        { topic: 'null', partitions: [1] },
      ])
      const nullLast = encodeRows([
        { topic: 'null', partitions: [0] },
        { topic: null, partitions: [2] },
      ])

      expect(MemberAssignment.decode(nullAfterLiteral).assignment).toEqual({ null: [0, 1] })
      expect(MemberAssignment.decode(nullFirst).assignment).toEqual({ null: [0, 1] })
      expect(MemberAssignment.decode(nullBetween).assignment).toEqual({ null: [0, 2, 1] })
      expect(MemberAssignment.decode(nullLast).assignment).toEqual({ null: [0, 2] })
    })

    test('decode keeps repeated __proto__, constructor and toString topics as own data properties', () => {
      const buffer = encodeRows([
        { topic: '__proto__', partitions: [1] },
        { topic: 'constructor', partitions: [0] },
        { topic: 'toString', partitions: [2] },
        { topic: '__proto__', partitions: [1, 3] },
        { topic: 'constructor', partitions: [4] },
        { topic: 'toString', partitions: [2] },
      ])

      const { assignment } = MemberAssignment.decode(buffer)

      expect(Object.getPrototypeOf(assignment)).toBe(Object.prototype)
      for (const topic of ['__proto__', 'constructor', 'toString']) {
        expect(Object.prototype.hasOwnProperty.call(assignment, topic)).toBe(true)
      }
      expect(Object.getOwnPropertyDescriptor(assignment, '__proto__').value).toEqual([1, 1, 3])
      expect(assignment.constructor).toEqual([0, 4])
      expect(assignment.toString).toEqual([2, 2])
    })
  })
})
