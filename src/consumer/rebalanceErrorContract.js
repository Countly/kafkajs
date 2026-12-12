const {
  KafkaJSError,
  KafkaJSNonRetriableError,
  KafkaJSCommitFailedError,
  isLostMember,
  isRevoked,
  isFencedInstance,
  isUnknownMemberId,
  isStaleCoordinator,
  isPollIntervalExceeded,
  isFatalMembership,
  lookupOutcomeOf,
  CONSUMER_PROTOCOL_UNSUPPORTED,
} = require('../errors')

/**
 * The four places a rebalance-class error can arrive. They agree on the action today; the
 * parameter exists so each column of the contract has a named case and so a typo throws instead
 * of being classified as something.
 */
const REBALANCE_PATHS = {
  MEMBERSHIP: 'membership',
  HEARTBEAT: 'heartbeat',
  OFFSET_COMMIT: 'offset-commit',
  FETCH: 'fetch',
}

const PATH_VALUES = new Set(Object.values(REBALANCE_PATHS))

const COORDINATOR_LOAD_IN_PROGRESS = 14
const NOT_COORDINATOR = 16
const GROUP_AUTHORIZATION_FAILED = 30
const INVALID_REQUEST = 42
const UNKNOWN_MEMBER_ID = 25
const FENCED_MEMBER_EPOCH = 110
const STALE_MEMBER_EPOCH = 113
const GROUP_ID_NOT_FOUND = 69
const MAX_CAUSE_DEPTH = 8

/**
 * Walks an error's `cause` chain up to `MAX_CAUSE_DEPTH`, enforcing provenance across wrappers:
 * transparent wrappers (no `code`) and compatible status-preserving wrappers (same `code`) may be
 * traversed, whereas any intervening or outer layer carrying a conflicting `code` breaks
 * attribution immediately, even if another layer later in the chain agrees with an outer layer.
 *
 * A matched target is only accepted when its own `code` agrees with any preceding coded layer, so
 * an independent coded wrapper cannot attribute a codeless inner refusal or slot error either.
 *
 * @template T
 * @param {unknown} error the thrown error
 * @param {(cause: object) => T|null|undefined} match inspects one compatible layer in the chain
 * @returns {T|null} the first match, or null when no compatible layer matches
 */
const walkAttributedCauses = (error, match) => {
  let requiredCode
  for (
    let cause = error, depth = 0;
    cause && typeof cause === 'object' && depth < MAX_CAUSE_DEPTH;
    cause = cause.cause, depth++
  ) {
    if (cause.code != null) {
      if (requiredCode != null && cause.code !== requiredCode) return null
      requiredCode = cause.code
    }
    if (requiredCode == null || cause.code === requiredCode) {
      const result = match(cause)
      if (result != null) return result
    }
  }
  return null
}

/**
 * `walkAttributedCauses` over the group answers an error carries. A coordinator lookup that ended
 * carries none: its causes are FindCoordinator results and its wrappers' codes are copies, so its
 * own outcome decides, never this contract.
 * @template T
 * @param {unknown} error the thrown error
 * @param {(cause: object) => T|null|undefined} match inspects one compatible layer in the chain
 * @returns {T|null} the first match, or null for an ended lookup and when no layer matches
 */
const walkGroupAnswers = (error, match) =>
  lookupOutcomeOf(error) !== null ? null : walkAttributedCauses(error, match)

/**
 * Reads a private stamp off an error or a compatible attributed layer in its cause chain.
 *
 * A retrier re-wraps an error it will not retry (`KafkaJSNonRetriableError`, `KafkaJSNumberOfRetriesExceeded`)
 * and the wrapper keeps `type` and `code` but none of the symbol stamps, so without this walk the answer of a
 * request sent under an old generation or membership would read as one about the current one.
 * Conflicting status codes break attribution so an unrelated outer status cannot inherit stamps from a deeper cause.
 * @param {unknown} error
 * @param {symbol} stamp
 * @returns {*} the stamp's value, undefined when no compatible layer carries it
 */
const carried = (error, stamp) => {
  const value = walkAttributedCauses(error, (cause) => cause[stamp])
  return value === null ? undefined : value
}

/**
 * Marks an error as one an OffsetCommit produced.
 *
 * Symbol-keyed for the same reason `SENT_GENERATION` is: it never reaches a user's logger or a
 * JSON dump. It exists because a commit failure is not classified where it is raised - an
 * auto-commit's error travels out through the fetch round and is classified on the FETCH path -
 * so the request that drew it has to be recorded on the error itself.
 */
const OFFSET_COMMIT_ORIGIN = Symbol('rebalance:offsetCommit')
const HEARTBEAT_ORIGIN = Symbol('rebalance:heartbeat')
const COMMIT_REFUSAL_ORIGIN = Symbol('rebalance:commitRefusal')
const requestOwners = new WeakMap()
const handlerCrashes = new WeakSet()
const membershipFatalDispositions = new WeakMap()

/**
 * Records the result of handling an independent application failure. The retry error can copy
 * a protocol code from its cause, so crash policy needs the disposition as well as the code.
 * @param {Error} error the final retry outcome
 * @returns {Error} the same error
 */
const markHandlerCrash = (error) => {
  handlerCrashes.add(error)
  return error
}

/** @param {Error} error the crash outcome @returns {boolean} whether a handler failure caused it */
const isHandlerCrash = (error) => handlerCrashes.has(error)

/**
 * Records the bounded consumer-protocol fatal disposition for a crash error so crash supervision
 * does not re-walk an inner matched error past the original classification depth limit.
 * @param {Error} error the crash outcome
 * @param {boolean} fatal whether the bounded classification was fatal
 * @returns {Error} the same error
 */
const markMembershipCrashFatal = (error, fatal) => {
  if (error && typeof error === 'object') {
    membershipFatalDispositions.set(error, Boolean(fatal))
  }
  return error
}

/**
 * Reads a carried bounded fatal disposition for a crash outcome, or undefined when none was
 * recorded.
 * @param {unknown} error the crash outcome
 * @returns {boolean|undefined}
 */
const membershipCrashFatal = (error) =>
  error && typeof error === 'object' ? membershipFatalDispositions.get(error) : undefined

/**
 * Names this consumer run without keeping its ownership object alive on a public error.
 * @param {object|undefined} ownership the request's own membership fence
 * @returns {symbol|true} the run identity or an unscoped request stamp
 */
const requestOwner = (ownership) => {
  if (!ownership) return true
  if (!requestOwners.has(ownership)) requestOwners.set(ownership, Symbol('consumer request owner'))
  return requestOwners.get(ownership)
}

/**
 * @param {Error} error a heartbeat failure exposed to a handler
 * @param {object} ownership the membership fence of the consumer that sent it
 * @returns {Error} the same error
 */
const stampHeartbeat = (error, ownership) => {
  if (error && typeof error === 'object') error[HEARTBEAT_ORIGIN] = requestOwner(ownership)
  return error
}

/**
 * @param {KafkaJSCommitFailedError} error a refusal made by the consumer before transmission
 * @param {object} ownership the membership fence that refused
 * @param {number} token the membership the caller captured
 * @returns {KafkaJSCommitFailedError} the same refusal
 */
const stampCommitRefusal = (error, ownership, token) => {
  error[COMMIT_REFUSAL_ORIGIN] = requestOwner(ownership)
  stampOwnership(error, token)
  return error
}

/**
 * Records that this error answered an OffsetCommit.
 * @param {Error} error
 * @param {object} [ownership] the membership fence of the consumer that sent it
 * @returns {Error} the same error
 */
const stampOffsetCommit = (error, ownership) => {
  if (error) {
    error[OFFSET_COMMIT_ORIGIN] = ownership
      ? requestOwner(ownership)
      : (error[OFFSET_COMMIT_ORIGIN] ?? true)
  }

  return error
}

/**
 * Direct per-layer check for a vanished group answering an OffsetCommit.
 * @param {object} cause one error layer in a cause chain
 * @returns {boolean}
 */
const isDirectDeletedGroupCommit = (cause) =>
  cause.code === GROUP_ID_NOT_FOUND && Boolean(cause[OFFSET_COMMIT_ORIGIN])

/**
 * Whether a vanished group answered this member's OffsetCommit.
 *
 * Apache Kafka's `OffsetMetadataManager.validateOffsetCommit` answers `GROUP_ID_NOT_FOUND` (69) at
 * OffsetCommit v9 and above where v8 answered `ILLEGAL_GENERATION` (22) - the version branch is
 * explicit in the broker, and this client negotiates v9 against every Kafka 4.x broker. The two
 * codes mean the same thing to a member (the group it committed under is gone), so 69 takes the
 * verdict 22 has always taken: give up the uncommitted offsets and rejoin, rather than crash.
 * Scoped to the commit path by the stamp, so 69 keeps its own meaning everywhere else - it is
 * still a non-retriable "no such group" for `admin.fetchOffsets`, and still the signal that routes
 * a `ConsumerGroupDescribe` row to the classic API.
 * @see https://github.com/apache/kafka/blob/4.3/group-coordinator/src/main/java/org/apache/kafka/coordinator/group/OffsetMetadataManager.java
 * @param {Error} error
 * @returns {boolean}
 */
const isDeletedGroupCommit = (error) =>
  Boolean(walkAttributedCauses(error, (cause) => (isDirectDeletedGroupCommit(cause) ? true : null)))

/**
 * Finds the compatible attributed layer that carries an OffsetCommit origin stamp.
 * @param {unknown} error
 * @returns {Error|null}
 */
const attributedOffsetCommit = (error) =>
  walkAttributedCauses(error, (cause) => (cause[OFFSET_COMMIT_ORIGIN] != null ? cause : null))

/**
 * Whether an error came from an OffsetCommit this client sent: its coordinator lookup, the request
 * or its answer.
 * @param {unknown} error
 * @returns {boolean}
 */
const isOffsetCommitError = (error) =>
  error !== null && typeof error === 'object' && Boolean(attributedOffsetCommit(error))

/**
 * Marks an error a current consumer-group heartbeat answered with a code that ends the membership
 * although the code table does not list it as fatal: GROUP_ID_NOT_FOUND to a member still in the
 * group, or any other numeric code the heartbeat does not handle. The mark, not the public code,
 * carries the decision, so a policy that rewrites `code` cannot reopen it.
 */
const HEARTBEAT_FATAL = Symbol('rebalance:heartbeatFatal')

/**
 * Records that the heartbeat that answered this error ended the membership.
 * @param {Error} error the decoded answer
 * @returns {Error} the same error
 */
const stampHeartbeatFatal = (error) => {
  error[HEARTBEAT_FATAL] = true
  return error
}

/**
 * Direct per-layer check for a heartbeat answer marked fatal.
 * @param {object} cause one error layer in a cause chain
 * @returns {boolean}
 */
const isDirectHeartbeatFatal = (cause) => Boolean(cause[HEARTBEAT_FATAL])

/**
 * @param {unknown} error
 * @returns {boolean} whether a current heartbeat answer marked this error or one it wraps fatal
 */
const isHeartbeatFatal = (error) => Boolean(carried(error, HEARTBEAT_FATAL))

/** The message the Java client gives when the cluster cannot speak the new group protocol. */
const CONSUMER_PROTOCOL_UNSUPPORTED_MESSAGE =
  "The cluster does not support the new CONSUMER group protocol. Set groupProtocol: 'classic' on the consumer until the cluster is upgraded."

/**
 * Direct per-layer check for an error that ends a consumer-protocol membership for good.
 * @param {object} cause one error layer in a cause chain
 * @returns {boolean}
 */
const isDirectConsumerProtocolFatal = (cause) =>
  isDirectHeartbeatFatal(cause) ||
  isFatalMembership(cause) ||
  isFencedInstance(cause) ||
  cause.code === GROUP_AUTHORIZATION_FAILED ||
  cause.code === INVALID_REQUEST

/**
 * Every error that ends a consumer-protocol membership for good.
 *
 * Includes a heartbeat answer marked fatal by `stampHeartbeatFatal`. Wider than the exported
 * `isFatalMembership` by two codes, on purpose: a fenced instance id, a
 * group authorization failure and a malformed request are all fatal to a member of a consumer-type
 * group, but the exported predicate is also honoured on the classic path - where adding them would
 * change behaviour no decision asked to change.
 * @param {Error} error
 * @returns {boolean}
 */
const isConsumerProtocolFatal = (error) =>
  Boolean(walkGroupAnswers(error, (cause) => (isDirectConsumerProtocolFatal(cause) ? true : null)))

/**
 * Classifies one rebalance-class error. A coordinator lookup that ended is no group answer: no
 * action, whatever code it copied.
 *
 * The consumer-protocol rows are the coordinator's own handling of the same codes: a loading
 * coordinator is retried by the heartbeat itself rather than being treated as a rebalance, a moved
 * coordinator is re-found, and the group-level failures are not rejoined into.
 *
 * @see https://cwiki.apache.org/confluence/display/KAFKA/KIP-848%3A+The+Next+Generation+of+the+Consumer+Rebalance+Protocol
 * @see https://github.com/apache/kafka/blob/4.3/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractHeartbeatRequestManager.java
 * @param {Error} error
 * @param {string} path one of `REBALANCE_PATHS`
 * @param {{ kind?: 'classic' | 'consumer' | 'manual' }} [membership] which membership protocol raised it. The
 *   default keeps every classic caller's answer identical; three codes classify differently under
 *   the consumer protocol, where a coordinator move is not a rebalance and the group's fatal errors
 *   must not be rejoined into
 * @returns {{ action: 'lost'|'revoked'|'retry-coordinator'|null, fatal: boolean,
 *   clearsMemberId: boolean }}
 * @throws {Error} when `path` is not one of the four known paths
 */
const rebalanceActionOnLayer = (error, path, { kind }) => {
  if (kind === 'manual' || lookupOutcomeOf(error) !== null) {
    return { action: null, fatal: false, clearsMemberId: false }
  }

  if (isPollIntervalExceeded(error)) {
    return { action: 'lost', fatal: false, clearsMemberId: true }
  }

  // Before every other row, and for both protocols: the member id is still valid (only the group
  // is gone), so this is the ILLEGAL_GENERATION verdict, not the UNKNOWN_MEMBER_ID one. A single
  // consumer-protocol layer bearing both commit-origin and heartbeat-fatal stamps keeps its fatal
  // heartbeat disposition.
  if (isDirectDeletedGroupCommit(error)) {
    return {
      action: 'lost',
      fatal: kind === 'consumer' && isDirectHeartbeatFatal(error),
      clearsMemberId: false,
    }
  }

  if (kind === 'consumer') {
    // A loading coordinator is retried by the membership itself and is not a rebalance at all;
    // a coordinator that moved is simply re-found. Both are matched by `isRebalancing` below,
    // which is why they have to be answered first.
    if (error.code === COORDINATOR_LOAD_IN_PROGRESS) {
      return { action: null, fatal: false, clearsMemberId: false }
    }

    if (isStaleCoordinator(error)) {
      return { action: 'retry-coordinator', fatal: false, clearsMemberId: false }
    }

    if (isDirectConsumerProtocolFatal(error)) {
      return { action: 'lost', fatal: true, clearsMemberId: false }
    }

    if (isLostMember(error)) {
      // Never clears the member id, 25 included: this protocol generates its id once per membership
      // and keeps it across fencings, so a caller acting on `clearsMemberId` would be told to do
      // something the membership refuses to do anyway. Saying `false` here is what makes the
      // contract's answer and the membership's behaviour the same statement.
      return { action: 'lost', fatal: isFencedInstance(error), clearsMemberId: false }
    }
  }

  if (isLostMember(error)) {
    return {
      action: 'lost',
      fatal: isFencedInstance(error),
      clearsMemberId: isUnknownMemberId(error),
    }
  }

  // Before the revoked row: a coordinator that moved or is unavailable (15, 16) is looked up again
  // and the member keeps its membership, as the Java client marks it unknown and rejoins nothing.
  // @see https://github.com/apache/kafka/blob/4.3.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java
  if (isStaleCoordinator(error)) {
    return { action: 'retry-coordinator', fatal: false, clearsMemberId: false }
  }

  // Also before the revoked row: a coordinator still loading the group (14) is retried, not
  // rejoined, as the consumer row answers it and as the Java client's classic commit retries it.
  // @see https://github.com/apache/kafka/blob/4.3.1/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java
  if (error.code === COORDINATOR_LOAD_IN_PROGRESS) {
    return { action: null, fatal: false, clearsMemberId: false }
  }

  if (isRevoked(error)) {
    return { action: 'revoked', fatal: false, clearsMemberId: false }
  }

  return { action: null, fatal: false, clearsMemberId: false }
}

/**
 * Resolves the compatible attributed layer, rebalance action, reason, and ownership stamp in one
 * bounded traversal across transparent and status-preserving wrappers, stopping at the first
 * conflicting status code.
 * @param {Error} error
 * @param {string} path one of `REBALANCE_PATHS`
 * @param {{ kind?: 'classic' | 'consumer' | 'manual' }} [membership]
 * @returns {{ error: Error, action: 'lost'|'revoked'|'retry-coordinator'|null, fatal: boolean,
 *   heartbeatFatal: boolean, clearsMemberId: boolean,
 *   reason: 'lost'|'fenced'|'poll-interval-exceeded'|'rebalance-in-progress'|'coordinator-changed'|null,
 *   sentOwnership: number|undefined, sentGeneration: number|undefined,
 *   sentMembership: number|undefined }|null}
 */
const resolveRebalanceAction = (error, path, { kind = 'classic' } = {}) => {
  if (!PATH_VALUES.has(path)) {
    throw new Error(`Unknown rebalance path "${path}"`)
  }

  if (kind === 'manual' || lookupOutcomeOf(error) !== null) {
    return null
  }

  let matched = null
  let ownershipToken
  let generation
  let membershipRevision
  let heartbeatFatal = false
  walkAttributedCauses(error, (cause) => {
    if (ownershipToken === undefined && cause[SENT_OWNERSHIP] != null) {
      ownershipToken = cause[SENT_OWNERSHIP]
    }
    if (generation === undefined && cause[SENT_GENERATION] != null) {
      generation = cause[SENT_GENERATION]
    }
    if (membershipRevision === undefined && cause[SENT_MEMBERSHIP] != null) {
      membershipRevision = cause[SENT_MEMBERSHIP]
    }
    if (isDirectHeartbeatFatal(cause)) {
      heartbeatFatal = true
    }
    if (!matched) {
      const decision = rebalanceActionOnLayer(cause, path, { kind })
      if (decision.action !== null || cause.code === COORDINATOR_LOAD_IN_PROGRESS) {
        matched = {
          error: cause,
          ...decision,
          reason: rebalanceReasonOnLayer(cause, { kind }),
        }
      }
    }
    if (matched && kind === 'consumer' && !matched.fatal && heartbeatFatal) {
      matched.fatal = true
      if (matched.action !== 'lost') {
        matched.action = 'lost'
        matched.clearsMemberId = false
        matched.reason = 'lost'
      }
    }
    return null
  })

  return matched
    ? {
        ...matched,
        heartbeatFatal,
        sentOwnership: ownershipToken,
        sentGeneration: generation,
        sentMembership: membershipRevision,
      }
    : null
}

const rebalanceAction = (error, path, { kind = 'classic' } = {}) => {
  const resolved = resolveRebalanceAction(error, path, { kind })
  return resolved
    ? { action: resolved.action, fatal: resolved.fatal, clearsMemberId: resolved.clearsMemberId }
    : { action: null, fatal: false, clearsMemberId: false }
}

/**
 * Finds the consumer request error behind a coordinator outage a handler rethrew, including
 * through transparent or status-preserving wrappers. Both this consumer's request stamp and the
 * outage code must sit on the same error object, and any outer or intervening layer carrying a
 * conflicting status code breaks attribution. The code must be the request's answer: a lookup
 * that ended before the request was sent copies a code but is no outage of this kind.
 * @param {unknown} error what a handler threw
 * @param {object|undefined} ownership the consumer's membership fence
 * @returns {{ requestClass: 'commit'|'heartbeat', error: Error }|null} the matched request error
 *   and outage class, or null when the error is not this consumer's coordinator outage
 */
const ownCoordinatorOutage = (error, ownership) => {
  const owner = ownership && requestOwners.get(ownership)
  if (!owner) return null
  return walkAttributedCauses(error, (cause) => {
    if (lookupOutcomeOf(cause) !== null) return null
    const commitOutage =
      cause[OFFSET_COMMIT_ORIGIN] === owner &&
      (cause.code === NOT_COORDINATOR || cause.code === COORDINATOR_LOAD_IN_PROGRESS)
    const heartbeatOutage = cause[HEARTBEAT_ORIGIN] === owner && cause.code === NOT_COORDINATOR
    if (commitOutage || heartbeatOutage) {
      return { requestClass: commitOutage ? 'commit' : 'heartbeat', error: cause }
    }
    return null
  })
}

/**
 * Whether a single error layer carries an ownership token that has already been replaced.
 * @param {object|null|undefined} ownership the run's GroupOwnership
 * @param {object} cause one error layer in a cause chain
 * @returns {boolean}
 */
const isLayerObsoleteOwnership = (ownership, cause) => {
  const token = cause[SENT_OWNERSHIP]
  return Boolean(ownership && token != null && token !== ownership.token())
}

/**
 * Whether an error or a compatible attributed layer in its cause chain carries an ownership token
 * that has already been replaced. Any outer or intervening layer carrying a conflicting status
 * code breaks attribution, so an independent outer status cannot inherit an old ownership token
 * from an unrelated inner cause.
 * @param {unknown} error the error to inspect
 * @param {object|null|undefined} ownership the run's GroupOwnership
 * @returns {boolean}
 */
const hasObsoleteAttributedOwnership = (error, ownership) => {
  if (!ownership) return false
  return (
    walkAttributedCauses(error, (cause) => {
      const token = cause[SENT_OWNERSHIP]
      if (token == null) return null
      return token !== ownership.token()
    }) ?? false
  )
}

/**
 * Whether a single error layer itself represents a rebalance-class answer or loading coordinator,
 * inspecting stamps directly on `cause` rather than walking causes unrestrictedly.
 * @param {object} cause one error layer in a cause chain
 * @param {'classic'|'consumer'|'manual'} kind the membership protocol
 * @returns {boolean}
 */
const isDirectRebalanceOrLoading = (cause, kind) => {
  if (kind === 'manual') return false
  if (cause.code === COORDINATOR_LOAD_IN_PROGRESS) return true
  if (isPollIntervalExceeded(cause)) return true
  if (isDirectDeletedGroupCommit(cause)) return true
  if (kind === 'consumer' && isDirectConsumerProtocolFatal(cause)) {
    return true
  }
  return isLostMember(cause) || isStaleCoordinator(cause) || isRevoked(cause)
}

/**
 * Whether a non-handler loop error is a membership-dependent answer or local authority refusal
 * whose membership or epoch has been replaced, so a rejoin has already made it moot. Independent
 * errors (such as `TOPIC_AUTHORIZATION_FAILED` on an automatic commit) are never obsolete merely
 * because the request carried an earlier ownership token. Ownership, epoch and request-origin
 * stamps are read directly on each attributed layer so a conflicting status code breaks
 * attribution end to end.
 * @param {unknown} error the loop error to inspect
 * @param {object} group the current consumer group and its membership authority
 * @returns {boolean} true only for a membership-dependent answer or authority refusal whose
 *   membership or epoch has been replaced
 */
const isObsoleteLoopError = (error, group) => {
  const { ownership, kind } = group
  return (
    walkGroupAnswers(error, (cause) => {
      const hasOwnershipStamp = cause[SENT_OWNERSHIP] != null
      const obsoleteOwner = isLayerObsoleteOwnership(ownership, cause)
      if (cause instanceof KafkaJSCommitFailedError) {
        return hasOwnershipStamp ? obsoleteOwner : null
      }
      if (
        kind === 'consumer' &&
        cause.code === STALE_MEMBER_EPOCH &&
        Boolean(cause[OFFSET_COMMIT_ORIGIN])
      ) {
        if (obsoleteOwner) return true
        const epoch = cause[SENT_GENERATION]
        const current = group.generationId
        if (epoch != null && current != null) {
          return Number(epoch) !== Number(current)
        }
        return hasOwnershipStamp ? false : null
      }
      if (hasOwnershipStamp && isDirectRebalanceOrLoading(cause, kind)) {
        return obsoleteOwner
      }
      return null
    }) ?? false
  )
}

/**
 * Finds the consumer operation behind a handler failure, including through transparent or
 * status-preserving wrappers. Status and scope both matter: an error for another operation can
 * carry the same status code, and any outer or intervening layer carrying a conflicting status
 * code breaks attribution.
 * @param {unknown} error what the handler threw
 * @param {{ error: Error }|null} verdict the rebalance verdict the failure met, if any
 * @param {object} group the current group and its membership authority
 * @returns {{ error: Error, path: string }|'fold'|'stale'|null} a membership result, a consumed
 *   refusal, an obsolete answer, or an independent failure
 */
const handlerRebalanceDisposition = (error, verdict, group) => {
  const { ownership, kind } = group
  const owner = ownership && requestOwners.get(ownership)
  return walkAttributedCauses(error, (cause) => {
    if (cause === verdict?.error) return 'fold'
    if (!owner) return null
    const offsetCommit = cause[OFFSET_COMMIT_ORIGIN] === owner
    if (
      cause instanceof KafkaJSCommitFailedError &&
      (offsetCommit || cause[COMMIT_REFUSAL_ORIGIN] === owner)
    ) {
      if (isLayerObsoleteOwnership(ownership, cause)) return 'stale'
      if (verdict) return 'fold'
    }
    const path = offsetCommit
      ? REBALANCE_PATHS.OFFSET_COMMIT
      : cause[HEARTBEAT_ORIGIN] === owner
        ? REBALANCE_PATHS.HEARTBEAT
        : null
    if (!path) return null
    if (kind === 'consumer' && offsetCommit && cause.code === STALE_MEMBER_EPOCH) {
      const epoch = cause[SENT_GENERATION]
      const current = group.generationId
      if (
        isLayerObsoleteOwnership(ownership, cause) ||
        (epoch != null && current != null && Number(epoch) !== Number(current))
      ) {
        return 'stale'
      }
      return null
    }
    const { action } = rebalanceActionOnLayer(cause, path, { kind })
    if (action === 'lost' || action === 'revoked') {
      if (isLayerObsoleteOwnership(ownership, cause)) return 'stale'
      return { error: cause, path }
    }
    return null
  })
}

/**
 * The reason string a rebalance round reports for one error.
 *
 * The consumer-protocol rows follow the coordinator's own vocabulary: an unknown member id and a
 * stale member epoch both mean the coordinator has stopped recognising this member, which it calls
 * fencing rather than loss.
 *
 * @see https://cwiki.apache.org/confluence/display/KAFKA/KIP-848%3A+The+Next+Generation+of+the+Consumer+Rebalance+Protocol
 * @see https://github.com/apache/kafka/blob/4.3/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractHeartbeatRequestManager.java
 * @param {Error} error
 * @param {{ kind?: 'classic' | 'consumer' | 'manual' }} [membership]
 * @returns {'lost'|'fenced'|'poll-interval-exceeded'|'rebalance-in-progress'|'coordinator-changed'|null}
 *   null for an error that is not a rebalance at all. `assignment-changed` is never returned: it is
 *   supplied by whoever raises the verdict, because no error describes it
 */
const rebalanceReasonOnLayer = (error, { kind }) => {
  if (isPollIntervalExceeded(error)) {
    return 'poll-interval-exceeded'
  }

  if (isDirectDeletedGroupCommit(error)) {
    return 'lost'
  }

  if (kind === 'consumer') {
    if (error.code === UNKNOWN_MEMBER_ID || error.code === FENCED_MEMBER_EPOCH) {
      return 'fenced'
    }

    if (isDirectConsumerProtocolFatal(error)) {
      return 'lost'
    }
  }

  if (isLostMember(error)) {
    return 'lost'
  }

  if (error.type === 'REBALANCE_IN_PROGRESS') {
    return 'rebalance-in-progress'
  }

  if (isRevoked(error) || isStaleCoordinator(error)) {
    return 'coordinator-changed'
  }

  return null
}

const rebalanceReason = (error, { kind = 'classic' } = {}) => {
  if (kind === 'manual') return null
  return walkGroupAnswers(error, (cause) => rebalanceReasonOnLayer(cause, { kind }))
}

/**
 * The internal error the poll-interval guard raises. Not a public class (none is added by this
 * release) and never thrown at a user: it exists so the verdict paths, all of which are
 * error-shaped, can carry the guard like any broker error.
 * @param {{ elapsedMs: number, maxPollInterval: number }} details
 * @returns {KafkaJSError}
 */
const pollIntervalExceededError = ({ elapsedMs, maxPollInterval }) => {
  const error = new KafkaJSError(
    `The consumer took ${elapsedMs} ms between handler invocations, longer than maxPollInterval (${maxPollInterval} ms)`,
    { retriable: false }
  )
  error.type = 'POLL_INTERVAL_EXCEEDED'
  error.elapsedMs = elapsedMs
  error.maxPollInterval = maxPollInterval
  return error
}

/**
 * The verdict a new target assignment raises. Never surfaces to a user: the verdict paths are all
 * error-shaped, and this one carries no failure at all.
 * @returns {KafkaJSError}
 */
const assignmentChangedError = () => {
  const error = new KafkaJSError('The group coordinator assigned a different set of partitions', {
    retriable: false,
  })
  error.type = 'ASSIGNMENT_CHANGED'
  return error
}

/**
 * Fails whatever the membership is waiting on because the consumer is stopping. The round loop
 * returns rather than rethrowing when it sees this while a stop is in progress, so a normal
 * shutdown reports no crash.
 * @param {Error} [cause] the failure the stop overtook, for a call that was already admitted
 * @returns {KafkaJSError}
 */
const consumerStoppingError = (cause) => {
  const error = new KafkaJSError('The consumer is stopping', { retriable: false, cause })
  error.type = 'CONSUMER_STOPPING'
  return error
}

/**
 * The deadline a join is allowed to take. Retriable on purpose: a coordinator that is still loading
 * answers an error the membership swallows, so without a deadline the round would never settle and
 * a stop would never complete - and the right response to it is another attempt, not a crash.
 * @param {{ rebalanceTimeoutMs: number }} details
 * @returns {KafkaJSError}
 */
const joinDeadlineError = ({ rebalanceTimeoutMs }) => {
  const error = new KafkaJSError(`Timed out joining the group after ${rebalanceTimeoutMs} ms`, {
    retriable: true,
  })
  error.type = 'JOIN_DEADLINE_EXCEEDED'
  return error
}

/**
 * @param {Error} error
 * @returns {boolean} whether the error is a round's join deadline (see `joinDeadlineError`)
 */
const isJoinDeadline = (error) => error?.type === 'JOIN_DEADLINE_EXCEEDED'

/**
 * The cluster cannot speak the new group protocol: it answered UNSUPPORTED_VERSION to a heartbeat,
 * or it advertises no version of the heartbeat API at all.
 * @see https://cwiki.apache.org/confluence/display/KAFKA/KIP-848%3A+The+Next+Generation+of+the+Consumer+Rebalance+Protocol
 * @param {Error} [cause] the answer that proved it, when there was one
 * @returns {KafkaJSNonRetriableError}
 */
const unsupportedConsumerProtocolError = (cause) => {
  const error = new KafkaJSNonRetriableError(CONSUMER_PROTOCOL_UNSUPPORTED_MESSAGE)
  error.type = CONSUMER_PROTOCOL_UNSUPPORTED

  if (cause && cause.code != null) {
    error.code = cause.code
  }

  return error
}

/**
 * The generation a group request was sent under, remembered on the error its answer produced.
 *
 * Symbol-keyed, so it never reaches a user's logger or a JSON dump of the error - it exists only
 * so a lost-membership answer can be matched against the generation the member holds now.
 */
const SENT_GENERATION = Symbol('rebalance:sentGenerationId')
const SENT_OWNERSHIP = Symbol('rebalance:sentOwnership')
const SENT_MEMBERSHIP = Symbol('rebalance:sentMembership')

/**
 * Records the generation a failing group request was sent under.
 * @param {Error} error
 * @param {number|null} generationId
 * @returns {Error} the same error
 */
const stampGeneration = (error, generationId) => {
  if (error && generationId != null) {
    error[SENT_GENERATION] = generationId
  }

  return error
}

/**
 * @param {Error} error
 * @returns {number|undefined} the generation the request behind this error was sent under
 */
const sentGeneration = (error) => error && carried(error, SENT_GENERATION)

/**
 * Records the membership identity captured before a group operation awaited anything.
 * @param {Error} error the operation's error
 * @param {number} token its membership identity
 * @returns {Error} the same error, with a private stamp
 */
const stampOwnership = (error, token) => {
  if (error && token != null && error[SENT_OWNERSHIP] == null) error[SENT_OWNERSHIP] = token
  return error
}

/** @param {Error} error @returns {number|undefined} its original membership identity */
const sentOwnership = (error) => error && carried(error, SENT_OWNERSHIP)

/**
 * Records the classic membership revision a group request was sent under, so an
 * UNKNOWN_MEMBER_ID answer that outlives its membership cannot forget a later one.
 * @param {Error} error the request's error
 * @param {number|undefined} revision the membership revision when the request started
 * @returns {Error} the same error, with a private stamp
 */
const stampMembership = (error, revision) => {
  if (error && revision != null && error[SENT_MEMBERSHIP] == null) error[SENT_MEMBERSHIP] = revision
  return error
}

/** @param {Error} error @returns {number|undefined} the membership revision its request began under */
const sentMembership = (error) => error && carried(error, SENT_MEMBERSHIP)

/**
 * Whether an answer belongs to a membership already replaced. Unstamped local errors use current.
 * @param {object|null} ownership the run's GroupOwnership, absent on isolated collaborators
 * @param {Error} error the answer to inspect before any state change
 * @returns {boolean} true only for a stamped obsolete answer
 */
const obsoleteOwnership = (ownership, error) => {
  const token = sentOwnership(error)
  return Boolean(ownership && token != null && token !== ownership.token())
}

/**
 * Reads the membership ownership token for a verdict without re-walking past its resolved cause
 * boundary. Classified verdicts carry `sentOwnership` (`number` or `null`); synthetic verdicts
 * that omit it fall back to reading the stamp from `verdict.error`.
 * @param {{ error?: Error, sentOwnership?: number|null }|null|undefined} verdict
 * @returns {number|null|undefined}
 */
const verdictOwnership = (verdict) =>
  verdict && verdict.sentOwnership !== undefined
    ? verdict.sentOwnership
    : sentOwnership(verdict?.error)

/**
 * Whether a verdict belongs to a membership already replaced. Classified verdicts use their
 * carried bounded attribution (`sentOwnership`); synthetic verdicts fall back to `verdict.error`.
 * @param {object|null|undefined} ownership the run's GroupOwnership
 * @param {{ error?: Error, sentOwnership?: number|null }|null|undefined} verdict
 * @returns {boolean} true only for a stamped obsolete verdict
 */
const isObsoleteVerdict = (ownership, verdict) => {
  const token = verdictOwnership(verdict)
  return Boolean(ownership && token != null && token !== ownership.token())
}

/**
 * Reads the classic membership revision for a verdict without re-walking past its resolved cause
 * boundary. Classified verdicts carry `sentMembership` (`number` or `null`); synthetic verdicts
 * that omit it fall back to reading the stamp from `verdict.error`.
 * @param {{ error?: Error, sentMembership?: number|null }|null|undefined} verdict
 * @returns {number|null|undefined}
 */
const verdictMembership = (verdict) =>
  verdict && verdict.sentMembership !== undefined
    ? verdict.sentMembership
    : sentMembership(verdict?.error)

/**
 * Learns a path-aware loss before cleanup or a retry can await anything.
 * @param {object|null} ownership the consumer's membership fence
 * @param {Error} error the original, stamped operation error
 * @param {string} path one of REBALANCE_PATHS
 * @param {'classic'|'consumer'|'manual'} kind the assignment protocol
 * @param {{ kind?: string, error?: Error, sentOwnership?: number|null, sentGeneration?: number|null }} [verdict]
 *   already-bounded verdict, when available, so ownership loss does not re-walk past the original bound
 * @returns {boolean} whether this current operation learned a path-aware loss
 */
const learnOwnershipLoss = (ownership, error, path, kind, verdict) => {
  if (!ownership) return false
  if (verdict) {
    if (verdict.kind !== 'lost' || isObsoleteVerdict(ownership, verdict)) {
      return false
    }
    ownership.lose(verdict.error, verdictOwnership(verdict) ?? ownership.token(), verdict)
    return true
  }
  const resolved = resolveRebalanceAction(error, path, { kind })
  if (
    resolved?.action !== 'lost' ||
    (resolved.sentOwnership != null && resolved.sentOwnership !== ownership.token())
  ) {
    return false
  }
  ownership.lose(resolved.error, resolved.sentOwnership ?? ownership.token(), {
    kind: 'lost',
    error: resolved.error,
    sentGeneration: resolved.sentGeneration ?? null,
  })
  return true
}

/**
 * Applies one generation-staleness rule at both ownership loss and verdict admission. Consumer
 * epochs may advance inside the same membership; only the ownership token can retire that work. A
 * manual run has no generation, so a sent generation is never a staleness signal for it.
 * @param {{ kind: string, error: Error }} verdict candidate membership verdict
 * @param {'classic'|'consumer'|'manual'} kind membership protocol
 * @param {number|null} generationId current generation or member epoch
 * @returns {boolean} true only for an old classic generation's non-static lost verdict
 */
const isStaleMembershipVerdict = (verdict, kind, generationId) => {
  if (verdict.kind !== 'lost' || isFencedInstance(verdict.error)) return false
  if (kind === 'consumer' || kind === 'manual') return false
  const sentUnder =
    verdict.sentGeneration !== undefined ? verdict.sentGeneration : sentGeneration(verdict.error)
  return generationId != null && sentUnder != null && sentUnder !== generationId
}

/** Topic errors a consumer's own target cannot outlive: they stop its run. */
const FATAL_TOPIC_ERRORS = ['INVALID_TOPIC_EXCEPTION', 'TOPIC_AUTHORIZATION_FAILED']

/**
 * Whether a metadata error for a topic of the consumer's own target, named or by id, stops its run.
 * @param {unknown} error
 * @returns {boolean}
 */
const isFatalTopicError = (error) => FATAL_TOPIC_ERRORS.includes(error?.type)

module.exports = {
  isStaleMembershipVerdict,
  isFatalTopicError,
  REBALANCE_PATHS,
  walkAttributedCauses,
  resolveRebalanceAction,
  rebalanceAction,
  rebalanceReason,
  handlerRebalanceDisposition,
  ownCoordinatorOutage,
  attributedOffsetCommit,
  hasObsoleteAttributedOwnership,
  isObsoleteLoopError,
  markHandlerCrash,
  isHandlerCrash,
  markMembershipCrashFatal,
  membershipCrashFatal,
  stampCommitRefusal,
  stampHeartbeat,
  isConsumerProtocolFatal,
  stampHeartbeatFatal,
  isHeartbeatFatal,
  stampOffsetCommit,
  isDeletedGroupCommit,
  isOffsetCommitError,
  pollIntervalExceededError,
  assignmentChangedError,
  consumerStoppingError,
  joinDeadlineError,
  isJoinDeadline,
  unsupportedConsumerProtocolError,
  stampGeneration,
  sentGeneration,
  stampOwnership,
  sentOwnership,
  stampMembership,
  sentMembership,
  obsoleteOwnership,
  verdictOwnership,
  verdictMembership,
  isObsoleteVerdict,
  learnOwnershipLoss,
}
