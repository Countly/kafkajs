const OffsetManager = require('../index')
const { withCoordinatorLeases } = require('../../../../testHelpers/coordinatorLeases')

describe('Consumer > OffsetMananger > seek', () => {
  let offsetManager, coordinator, cluster
  beforeEach(() => {
    const memberAssignment = {
      topic1: [0, 1, 2, 3],
      topic2: [0, 1, 2, 3, 4, 5],
    }

    coordinator = { offsetCommit: jest.fn() }
    cluster = withCoordinatorLeases({
      findGroupCoordinator: jest.fn(async () => coordinator),
      committedOffsets: () => ({}),
    })
    offsetManager = new OffsetManager({ cluster, memberAssignment, groupId: 'group' })
  })

  it('ignores the seek when the consumer is not assigned to the topic', async () => {
    await offsetManager.seek({ topic: 'topic3', partition: 0, offset: '100' })
    expect(cluster.findGroupCoordinator).not.toHaveBeenCalled()
    expect(coordinator.offsetCommit).not.toHaveBeenCalled()
  })

  it('ignores the seek when the consumer is not assigned to the partition', async () => {
    await offsetManager.seek({ topic: 'topic1', partition: 4, offset: '101' })
    expect(cluster.findGroupCoordinator).not.toHaveBeenCalled()
    expect(coordinator.offsetCommit).not.toHaveBeenCalled()
  })
})
