const { currentDeadline, checked } = require('../admin/deadline')
const { KafkaJSConnectionError } = require('../errors')
const { evaluateGuard, throwIfRefused } = require('../network/evaluateGuard')

/**
 * The one discovery-only bootstrap broker of a `BrokerPool`. It is built on the next configured
 * seed (the connection-pool builder awaits and rotates the seed list), carries no node id and
 * never enters the ordinary table: only Metadata fills that table. The pool detaches it once an
 * image names brokers, and builds a new one only while the ordinary table is empty: the first
 * connect, after a disconnect or a rebootstrap, or once every ordinary broker was removed.
 *
 * Its drains are recorded in the owning pool, so a disconnect reaches a detached bootstrap still
 * finishing written discovery work.
 */
class BootstrapTransport {
  /**
   * @param {import('./brokerPool')} owner the pool whose pool building, broker creation and drain
   *   records this transport uses
   */
  constructor(owner) {
    this.owner = owner
    /** @type {import('../broker')|null} */
    this.broker = null
    /** Advances on every detach, so a build started before it installs nothing. */
    this.epoch = 0
  }

  /**
   * Builds a bootstrap broker on the next seed in place of `previous` (null to fill an empty slot),
   * installs it, and only then retires `previous`, so the slot never holds a broker that is
   * tearing down. Concurrent builds into an empty slot return the first one installed; a build
   * whose slot changed meanwhile closes its pool unused.
   * @param {import('../broker')|null} previous the broker this build replaces
   * @param {object} [options]
   * @param {import('../producer/generation')} [options.fence] the producer lifecycle asking: once
   *   it closed, a pool built meanwhile is retired unused
   * @param {() => Error|null} [options.guard] caller refusal checked around the build
   * @param {() => boolean} [options.isCurrent] the caller's own routing identity
   * @param {(() => void)|null} [options.onBeforeRetire] called after the install and before
   *   `previous` retires; its drain is already recorded then
   * @returns {Promise<import('../broker')>} the installed bootstrap broker
   * @throws {Error} the caller's refusal, or a retriable error when the slot was superseded
   */
  async replace(previous, { fence, guard, isCurrent = () => true, onBeforeRetire = null } = {}) {
    const owner = this.owner
    fence?.check()
    checked(null)
    throwIfRefused(guard)
    const epoch = this.epoch
    const owns = () => isCurrent() && this.epoch === epoch && this.broker === previous
    const pool = await owner.buildConnectionPool(
      { role: 'bootstrap' },
      { fence, guard, isCurrent: owns }
    )
    if (!pool || fence?.closed || currentDeadline()?.guard() || evaluateGuard(guard) || !owns()) {
      if (pool) owner.closePool(pool)
      fence?.check()
      checked(null)
      throwIfRefused(guard)
      if (!previous && this.broker && isCurrent() && this.epoch === epoch) return this.broker
      throw new KafkaJSConnectionError('Bootstrap broker build was superseded')
    }
    this.broker = owner.createBroker({ connectionPool: pool, logger: owner.rootLogger })
    const completeDrain =
      previous && !owner.retiredBrokers.has(previous) ? owner.reserveDrain(previous) : null
    try {
      onBeforeRetire?.()
    } finally {
      try {
        if (previous && !previous.retired) owner.closeObsolete(previous)
      } finally {
        completeDrain?.(Promise.resolve())
      }
    }
    return this.broker
  }

  /**
   * Puts a ready-made broker in the slot (null empties it) and fences builds in progress, as a
   * completed build would. For a caller that owns the broker (a test double of the pool); the
   * caller retires the broker the slot held.
   * @param {import('../broker')|null} broker
   * @returns {void}
   */
  install(broker) {
    if (broker === this.broker) return
    this.broker = broker
    this.epoch += 1
  }

  /**
   * Empties the slot and fences builds in progress, ending their wait for the user's `brokers`
   * function, which may never answer. The caller retires the returned broker.
   * @returns {import('../broker')|null} the broker the slot held
   */
  take() {
    const broker = this.broker
    this.broker = null
    this.epoch += 1
    this.owner.connectionPoolBuilder.stopWaiting?.()
    return broker
  }

  /**
   * Empties the slot and retires its broker in the background: requests it already wrote finish
   * within the drain bound, queued ones reject as retriable.
   * @returns {void}
   */
  detach() {
    const broker = this.take()
    if (broker) this.owner.closeObsolete(broker)
  }
}

module.exports = BootstrapTransport
