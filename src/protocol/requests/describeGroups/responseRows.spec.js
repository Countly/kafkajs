const { readResults } = require('./responseRows')

describe('Protocol > Requests > DescribeGroups > response rows', () => {
  const GROUP_ID_NOT_FOUND = 69
  const NOT_COORDINATOR = 16

  test('a row of a group that was not asked for is dropped, whatever its error', () => {
    const read = readResults(6, ['asked'])

    const { groups } = read({
      groups: [
        { groupId: 'other', errorCode: NOT_COORDINATOR },
        { groupId: 'asked', errorCode: 0 },
      ],
    })

    expect(groups).toEqual([{ groupId: 'asked', errorCode: 0 }])
  })

  test('an asked row carries its own error, and a missing group is a result from v6', () => {
    const { groups } = readResults(6, ['a', 'b'])({
      groups: [
        { groupId: 'a', errorCode: NOT_COORDINATOR },
        { groupId: 'b', errorCode: GROUP_ID_NOT_FOUND },
      ],
    })

    expect(groups[0].error).toMatchObject({ type: 'NOT_COORDINATOR_FOR_GROUP' })
    expect(groups[1]).toEqual({ groupId: 'b', errorCode: GROUP_ID_NOT_FOUND })
  })
})
