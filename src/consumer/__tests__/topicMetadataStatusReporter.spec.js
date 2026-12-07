const topicMetadataStatusReporter = require('../topicMetadataStatus')
const { events } = require('../instrumentationEvents')

const UNAVAILABLE = 'Subscribed topic unavailable; continuing healthy topics and retrying metadata'
const AVAILABLE = 'Subscribed topic metadata available again'

describe('Consumer > topicMetadataStatusReporter', () => {
  const unavailable = {
    topic: 't',
    status: 'unavailable',
    type: 'UNKNOWN_TOPIC_OR_PARTITION',
    code: 3,
  }
  const available = { topic: 't', status: 'available', type: null, code: 0 }

  const build = (overrides = {}) => {
    const logger = { warn: jest.fn(), info: jest.fn(), error: jest.fn() }
    const instrumentationEmitter = { emit: jest.fn() }
    const report = topicMetadataStatusReporter({
      groupId: 'g',
      logger,
      instrumentationEmitter,
      ...overrides,
    })
    return { report, logger, instrumentationEmitter }
  }

  test('warns and emits for an unavailable topic', () => {
    const { report, logger, instrumentationEmitter } = build()

    report(unavailable)

    const payload = { groupId: 'g', ...unavailable }
    expect(logger.warn).toHaveBeenCalledWith(UNAVAILABLE, payload)
    expect(logger.info).not.toHaveBeenCalled()
    expect(instrumentationEmitter.emit).toHaveBeenCalledTimes(1)
    expect(instrumentationEmitter.emit).toHaveBeenCalledWith(events.TOPIC_METADATA_STATUS, payload)
  })

  test('informs and emits for an available topic, naming no group as null', () => {
    const { report, logger, instrumentationEmitter } = build({ groupId: undefined })

    report(available)

    const payload = { groupId: null, ...available }
    expect(logger.info).toHaveBeenCalledWith(AVAILABLE, payload)
    expect(logger.warn).not.toHaveBeenCalled()
    expect(instrumentationEmitter.emit).toHaveBeenCalledWith(events.TOPIC_METADATA_STATUS, payload)
  })

  test('logs a failing log call and still emits', () => {
    const { report, logger, instrumentationEmitter } = build()
    logger.warn.mockImplementation(() => {
      throw new Error('sink down')
    })

    report(unavailable)

    expect(logger.error).toHaveBeenCalledWith(
      'Topic metadata status report failed',
      expect.objectContaining({ topic: 't' })
    )
    expect(instrumentationEmitter.emit).toHaveBeenCalledTimes(1)
  })

  test('logs a failing emit and survives a logger that fails again', () => {
    const { report, logger, instrumentationEmitter } = build()
    instrumentationEmitter.emit.mockImplementation(() => {
      throw new Error('listener failed')
    })
    logger.error.mockImplementation(() => {
      throw new Error('sink down')
    })

    expect(() => report(available)).not.toThrow()
    expect(logger.error).toHaveBeenCalledTimes(1)
  })
})
