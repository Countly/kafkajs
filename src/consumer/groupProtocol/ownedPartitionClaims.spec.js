const OwnedPartitionClaims = require('./ownedPartitionClaims')

const REVOKE_HINT = 'leave a partition out of every assignment until its owner has revoked it'

/**
 * Checks a plan that gives one member the listed topic rows, already decoded.
 * @param {OwnedPartitionClaims} claims what the members report owning
 * @param {string} memberId the one member that receives the rows
 * @param {{topic: string|null, partitions: number[]}[]} topics the assigned topic rows
 * @returns {void}
 */
const assertFor = (claims, memberId, topics) =>
  claims.assertPlan(
    [{ memberId, memberAssignment: null }],
    [{ version: 0, topics, userData: null }]
  )

describe('Consumer > groupProtocol > OwnedPartitionClaims', () => {
  test('a member without a report of owned partitions claims nothing', () => {
    const claims = new OwnedPartitionClaims([
      { memberId: 'a', ownedPartitions: null },
      { memberId: 'b' },
    ])
    expect(() => assertFor(claims, 'a', [{ topic: 't', partitions: [0] }])).not.toThrow()
    expect(() => assertFor(claims, 'b', [{ topic: 't', partitions: [0] }])).not.toThrow()
  })

  test('a member that names one partition twice is named once as its claimant', () => {
    const claims = new OwnedPartitionClaims([
      { memberId: 'a', ownedPartitions: [{ topic: 't', partitions: [0, 0] }] },
    ])
    expect(() => assertFor(claims, 'a', [{ topic: 't', partitions: [0] }])).not.toThrow()
    expect(() => assertFor(claims, 'b', [{ topic: 't', partitions: [0] }])).toThrow(
      `Cooperative rebalance would assign t-0 to b while a still owns it; ${REVOKE_HINT}`
    )
  })

  test('names every claimant, in order, when several members still own a partition', () => {
    const claims = new OwnedPartitionClaims([
      { memberId: 'b', ownedPartitions: [{ topic: 't', partitions: [0] }] },
      { memberId: 'a', ownedPartitions: [{ topic: 't', partitions: [0] }] },
    ])
    expect(() => assertFor(claims, 'c', [{ topic: 't', partitions: [0] }])).toThrow(
      `Cooperative rebalance would assign t-0 to c while a and b still own it; ${REVOKE_HINT}`
    )
  })

  test('a row that is not a Buffer assigns nothing when the rows are not pre-decoded', () => {
    const claims = new OwnedPartitionClaims([
      { memberId: 'a', ownedPartitions: [{ topic: 't', partitions: [0] }] },
    ])
    expect(() =>
      claims.assertPlan([
        { memberId: 'b', memberAssignment: null },
        { memberId: 'c', memberAssignment: 'not bytes' },
      ])
    ).not.toThrow()
  })

  test('refuses an assignment row that gives partitions to a null topic name', () => {
    const claims = new OwnedPartitionClaims([])
    expect(() => assertFor(claims, 'a', [{ topic: null, partitions: [1, 2] }])).toThrow(
      'Assignment for member "a" names a null topic with partitions [1, 2]; every assigned topic row must name a topic'
    )
  })
})
