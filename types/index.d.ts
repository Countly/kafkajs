/// <reference types="node" />

import * as tls from 'tls'
import * as net from 'net'

type Without<T, U> = { [P in Exclude<keyof T, keyof U>]?: never }
type XOR<T, U> = T | U extends object ? (Without<T, U> & U) | (Without<U, T> & T) : T | U

export class Kafka {
  constructor(config: KafkaConfig)
  producer(config?: ProducerConfig): Producer
  consumer(config: ConsumerConfig | DirectConsumerConfig): Consumer
  shareConsumer(config: ShareConsumerConfig): ShareConsumer
  admin(config?: AdminConfig): Admin
  logger(): Logger
}

export type BrokersFunction = () => string[] | Promise<string[]>

type SaslAuthenticationRequest = {
  encode: () => Buffer | Promise<Buffer>
}
type SaslAuthenticationResponse<ParseResult> = {
  decode: (rawResponse: Buffer) => Buffer | Promise<Buffer>
  parse: (data: Buffer) => ParseResult
}

export type Authenticator = {
  authenticate: () => Promise<void>
}

export type SaslAuthenticateArgs<ParseResult> = {
  request: SaslAuthenticationRequest
  response?: SaslAuthenticationResponse<ParseResult>
}

export type AuthenticationProviderArgs = {
  host: string
  port: number
  logger: Logger
  saslAuthenticate: <ParseResult>(
    args: SaslAuthenticateArgs<ParseResult>
  ) => Promise<ParseResult | void>
}

export type Mechanism = {
  mechanism: string
  authenticationProvider: (args: AuthenticationProviderArgs) => Authenticator
}

export interface KafkaConfig extends ClientTelemetryConfig {
  brokers: string[] | BrokersFunction
  ssl?: tls.ConnectionOptions | boolean
  sasl?: SASLOptions | Mechanism
  clientId?: string
  /** Whole ready budget in ms; omitted 10000 growing to 30000, explicit base alone stays flat. */
  connectionTimeout?: number
  /** Integer 1..2147483647, at least the explicit base. Max alone clamps the default base. */
  connectionTimeoutMax?: number
  /** Integer 0..2147483647; initial retry wait, default 50; base alone stays flat. */
  reconnectBackoff?: number
  /** Retry wait ceiling, default 1000; at least its base. */
  reconnectBackoffMax?: number
  /**
   * Idle milliseconds before an empty connection is closed. Default 540000; 0 disables.
   * Must be an integer 0..2147483647. The next request reconnects and renegotiates versions.
   * Preparation, queued requests and in-flight requests prevent reaping.
   */
  connectionsMaxIdle?: number
  /** Whole SASL exchange cap in ms, including supplier work; default 10000. */
  authenticationTimeout?: number
  reauthenticationThreshold?: number
  requestTimeout?: number
  enforceRequestTimeout?: boolean
  /**
   * The response-size limit, in bytes, the 4-byte length prefix excluded, handed to every broker
   * connection. Default 104857600 (100 MiB); an integer from 4 to 2147483647, else the
   * constructor throws `KafkaJSInvalidConfigurationError`. It is not `maxBytes`.
   */
  maxResponseSize?: number
  retry?: RetryOptions
  socketFactory?: ISocketFactory
  logLevel?: logLevel
  logCreator?: logCreator
  metadataRecoveryStrategy?: 'rebootstrap' | 'none'
  /**
   * Names the intended cluster and node in ApiVersions v5 (default `true`); `false` names none.
   * Rebootstrap on `REBOOTSTRAP_REQUIRED` is unchanged. Only `true` with `rebootstrap` names them.
   */
  metadataClusterCheck?: boolean
  metadataRecoveryRebootstrapTriggerMs?: number
  /**
   * Milliseconds the first connection waits for at least one bootstrap hostname to resolve in DNS,
   * an integer from 0 to 2147483647. `0` (the default) disables the check. After the deadline every
   * connect of that client rejects with `KafkaJSBootstrapResolutionError`; create a new client to
   * check again. Connections still dial the original hostname.
   */
  bootstrapResolveTimeout?: number
}

export interface ISocketFactoryArgs {
  host: string
  port: number
  /** The configured `ssl` as given: `true`, an options object, `false` or `null` (no TLS). */
  ssl: tls.ConnectionOptions | boolean | null
  onConnect: () => void
}

export type ISocketFactory = (args: ISocketFactoryArgs) => net.Socket

export interface OauthbearerProviderResponse {
  value: string
  /** SASL extensions sent with the token (RFC 7628 §3.1). */
  extensions?: Record<string, string>
}

/**
 * An `oauthBearerProvider` callback built by an `oauthBearer` helper. It shares one token
 * retrieval among concurrent authentications and refreshes the token ahead of its expiry.
 */
export interface OAuthBearerTokenProvider {
  (): Promise<OauthbearerProviderResponse>
  /** Aborts an in-flight request, clears the timers and rejects later calls. Idempotent. */
  close(): void
}

/** Options every `oauthBearer` provider factory accepts; each is optional. */
export interface OAuthBearerHelperOptions {
  /** One HTTP attempt in ms, headers and body included, clamped to the remaining budget. Default 5000. */
  timeout?: number
  /** Backoff between attempts in ms, doubling from `initial` up to `max`. Default 100 and 10000. */
  retry?: { initial?: number; max?: number }
  /** One retrieval in ms: supplier, file and key work, every attempt and backoff. Default 8000. */
  maxRetryTime?: number
  /** Fraction of the token lifetime after which it is refreshed. Default 0.8. */
  refreshWindow?: number
  /** Random spread around `refreshWindow`, as a fraction. Default 0.05. */
  refreshJitter?: number
  /** Earliest proactive refresh after a fetch, in ms. Default 60000. */
  minRefreshPeriod?: number
  /** Refresh at least this many ms before expiry where `minRefreshPeriod` allows. Default 300000. */
  refreshBuffer?: number
  /** A token counts as expired this many ms before its expiry. Default 30000. */
  clockSkew?: number
  /**
   * SASL extensions copied into every response. Checked when the helper is built, with the Java
   * client's rules: keys match `[A-Za-z]+` (`auth` is reserved) and values `[\x21-\x7E \t\r\n]+`.
   */
  extensions?: Record<string, string>
  /** Accept an `http:` endpoint on a literal loopback host, for tests only. Default false. */
  allowInsecure?: boolean
  /** The transport, for a proxy or a private certificate authority. Default the global `fetch`. */
  fetch?: typeof fetch
}

/** Returns a signed JWT assertion; called once per token request. */
export type AssertionSupplier = () => string | Promise<string>

/** Builders of the existing `oauthBearerProvider` callback, and a local assertion signer. */
export const oauthBearer: {
  /** The client-credentials grant, authenticated with a client secret or a client assertion. */
  clientCredentials(
    options: OAuthBearerHelperOptions & { tokenEndpointUrl: string; scope?: string; clientId: string } & (
        | { clientSecret: string; clientAssertion?: never }
        | { clientAssertion: AssertionSupplier; clientSecret?: never }
      )
  ): OAuthBearerTokenProvider
  /** The JWT-bearer grant: the supplied assertion is the grant. */
  jwtBearer(
    options: OAuthBearerHelperOptions & {
      tokenEndpointUrl: string
      assertion: AssertionSupplier
      scope?: string
    }
  ): OAuthBearerTokenProvider
  /** A token file, read again when it changes or its token nears expiry. */
  fileToken(options: OAuthBearerHelperOptions & { path: string }): OAuthBearerTokenProvider
  /** A supplier of locally signed JWT assertions; not a token provider. */
  signAssertion(options: {
    /** PEM text, a PEM Buffer, a private key object, or a file read again when it changes. */
    privateKey: string | Buffer | import('crypto').KeyObject | { file: string }
    /** Default RS256. ECDSA signatures use the JOSE encoding. */
    algorithm?: 'RS256' | 'RS384' | 'RS512' | 'ES256' | 'ES384' | 'ES512'
    /** Claims added to every assertion; `iat`, `nbf`, `exp` and `jti` come only from the options below. */
    claims?: { iss?: string; sub?: string; aud?: string | string[] } & Record<string, unknown>
    /** Seconds from `iat` to `exp`. Default 300. */
    expiresIn?: number
    /** Seconds `nbf` precedes `iat`. Default 60. */
    notBefore?: number
    /** Add a random UUID `jti`. Default false. */
    jti?: boolean
    /** The header's `kid`. */
    keyId?: string
    /** Decrypts an encrypted PEM key. */
    passphrase?: string
  }): AssertionSupplier
}

/** Environment-backed Kerberos authentication through the optional native peer.
 * Authentication creates a new context and never manages or renews tickets.
 */
export interface GssapiSaslOptions {
  /** Built-in mechanism name; custom Mechanism providers retain precedence. */
  mechanism: 'gssapi'
  /** Service component without @, slash or NUL; defaults to kafka. */
  serviceName?: string
  /** Credential principal and authorization identity; defaults to native credentials. */
  principal?: string
}

type SASLMechanismOptionsMap = {
  gssapi: Omit<GssapiSaslOptions, 'mechanism'>
  plain: { username: string; password: string }
  'scram-sha-256': { username: string; password: string }
  'scram-sha-512': { username: string; password: string }
  aws: {
    authorizationIdentity: string
    accessKeyId: string
    secretAccessKey: string
    sessionToken?: string
  }
  oauthbearer: {
    oauthBearerProvider: () => Promise<OauthbearerProviderResponse>
    /** SASL authorization identity; Apache Kafka requires it to equal the token's principal name. Empty means none. */
    authorizationIdentity?: string
  }
}

export type SASLMechanism = keyof SASLMechanismOptionsMap
type SASLMechanismOptions<T> = T extends SASLMechanism
  ? { mechanism: T } & SASLMechanismOptionsMap[T]
  : never
export type SASLOptions = SASLMechanismOptions<SASLMechanism>

export interface ProducerConfig extends ClientTelemetryConfig {
  /** Per-codec levels. Gzip: -1 or 1..9; zstd: -131072..22. Omission keeps codec defaults.
   * LZ4 levels are unavailable in lz4-napi and are rejected, as are Snappy levels.
   */
  compressionLevels?: { gzip?: number; zstd?: number }
  createPartitioner?: ICustomPartitioner
  /**
   * The producer's rack (KIP-1123): the `broker.rack` it runs in. It changes nothing unless
   * `rackAware` is true. Defaults to `''`; not a string is rejected.
   */
  rackId?: string
  /**
   * With a non-empty `rackId`, the built-in partitioners prefer the partitions whose leader is in
   * that rack for records without a key, and use every partition with a leader when none is.
   * Records with a partition or a key keep their partition, and a custom `createPartitioner` is
   * not affected. Defaults to `false`; true with an empty `rackId`, or not a boolean, is rejected.
   */
  rackAware?: boolean
  retry?: RetryOptions
  metadataMaxAge?: number
  allowAutoTopicCreation?: boolean
  /**
   * Idempotent produce (KIP-679): every record written once per partition, in order. Defaults to
   * true from 3.0.0; `false` runs without idempotence (ignored with a `transactionalId`). A
   * setting idempotence does not allow (`acks` other than -1 on a send, `maxInFlightRequests`
   * above 5 or null, `retry.retries` of 0) turns it off with a warning, or throws when
   * `idempotent: true`, a `transactionalId` or a `maxInFlightPerPartition` above 1 asked for it.
   */
  idempotent?: boolean
  transactionalId?: string
  transactionTimeout?: number
  /**
   * Maximum unacknowledged requests per broker connection. Defaults to 5 (Java parity).
   * Pass null for unbounded (the pre-3.0 behavior). Above 5, or null, is more than an idempotent
   * producer allows.
   */
  maxInFlightRequests?: number | null
  /**
   * Batches of one partition an idempotent producer may have unacknowledged at once: 1 to 5;
   * defaults to 1. Above 1 raises the throughput of a busy partition over a long round trip, for
   * more memory, and asks for idempotence as `idempotent: true` does. It then needs
   * `maxInFlightRequests` between this value and 5 (not null), and throws with
   * `idempotent: false` or a `transactionalId`.
   */
  maxInFlightPerPartition?: 1 | 2 | 3 | 4 | 5
  /**
   * ms a partition's batch waits for records of further sends before it goes out. An integer
   * from 0 to 2147483647; defaults to 0, which sends at once. Sends made in the same turn of the
   * event loop still merge into one request, and an idempotent producer still merges the sends
   * that queue behind a partition's batch in flight. Above 0, a lone send waits up to this long
   * for more records; use it to batch more under many independent callers.
   */
  linger?: number
  /**
   * Bytes of keys and values at which a batch is sent without waiting for `linger`. An integer of
   * at least 1; defaults to 16384 (Java parity).
   */
  batchSize?: number
  /**
   * Bound, in ms, on the waiting and the retries of one send (KIP-91); past it the send rejects
   * with `KafkaJSDeliveryTimeout`. Defaults to `retry.maxTotalTime` when that is set, else to
   * 120000 (Java parity), raised to `linger + requestTimeout` when that is larger. An explicit
   * value is an integer of at least `linger + requestTimeout` (`requestTimeout` at the default
   * `linger`) and at most 2147483647. The bound runs from the send and includes the
   * wait for `linger` and, on an idempotent producer, for the producer id. A queued or on-wire
   * request settles at the deadline; a late answer cannot settle the send again.
   */
  deliveryTimeout?: number
  /**
   * Bytes of sends the producer holds, charged as each record's wire size plus 64 (and 16 per
   * header), each send 1536 plus the backing stores its Buffer views keep alive, and each batch
   * 1024. Default 33554432 (32 MiB); an integer from 1 to Number.MAX_SAFE_INTEGER. With C this
   * value: admitted sends hold at most C and waiting sends, which keep their records, at most
   * another C; batch charges (1024 per live batch, taken without waiting) come on top, so the
   * total charge is at most about 13.6 C in the worst case (one empty record per batch) and about
   * 3 C for records of 1 KiB or more. A charge, not a limit on the process's memory. It also
   * bounds the records held at once (at most 2C / 88); there is no separate record count option.
   */
  bufferMemory?: number
  /**
   * How long, in ms, a send waits for buffer memory before rejecting with
   * KafkaJSBufferExhaustedError, capped by the delivery deadline. Default 60000; an integer from
   * 0 to 2147483647 (0 rejects at once when the buffer is full).
   */
  maxBlockMs?: number
  /**
   * The largest Produce request, in bytes, counting the whole frame: its length prefix, framing,
   * batch headers and records after compression. Default 1048576 (Java's `max.request.size`); an
   * integer from the minimum for this producer's identifiers (named in the error) to 2147483647. A
   * record that cannot fit rejects with KafkaJSRecordTooLargeError; a send of several records that
   * does not fit one request is split at record boundaries.
   */
  maxRequestSize?: number
  /**
   * Milliseconds an unpinned producer topic may remain unused before its metadata is forgotten.
   * Default 300000; an integer from 5000 through 2147483647.
   */
  metadataMaxIdle?: number
}

export interface Message {
  key?: Buffer | string | null
  value: Buffer | string | null
  partition?: number
  headers?: IHeaders
  /** Milliseconds since the epoch: a string, number, `Date` or `bigint`; a `Long` is accepted too. */
  timestamp?: string | number | Date | bigint
}

export interface PartitionerArgs {
  topic: string
  partitionMetadata: PartitionMetadata[]
  message: Message
}

export type ICustomPartitioner = () => (args: PartitionerArgs) => number
export type DefaultPartitioner = ICustomPartitioner
export type LegacyPartitioner = ICustomPartitioner

export const Partitioners: {
  DefaultPartitioner: DefaultPartitioner
  LegacyPartitioner: LegacyPartitioner
  /**
   * @deprecated Use DefaultPartitioner instead
   *
   * The JavaCompatiblePartitioner was renamed DefaultPartitioner
   * and made to be the default in 2.0.0.
   */
  JavaCompatiblePartitioner: DefaultPartitioner
  /**
   * KIP-794 uniform sticky partitioner, the producer's default when `createPartitioner` is
   * omitted (adaptive, sticking for `batchSize` bytes): keyless records stick to a partition for
   * `stickyBytes`, each record counting its wire size, keyed ones keep `DefaultPartitioner`'s
   * mapping unless `ignoreKeys`.
   */
  UniformStickyPartitioner: (options?: {
    stickyBytes?: number
    ignoreKeys?: boolean
    /**
     * Weight the choice of the next partition by queue depth (KIP-794). A boolean (a non-boolean
     * throws KafkaJSInvalidConfigurationError); default false for a partitioner you construct. The
     * producer's default partitioner is adaptive. For the previous non-adaptive sticky behavior pass
     * `createPartitioner: Partitioners.UniformStickyPartitioner({ stickyBytes: batchSize, adaptive:
     * false })` with the producer's `batchSize` (16384 by default).
     */
    adaptive?: boolean
  }) => ICustomPartitioner
}

export type PartitionMetadata = {
  partitionErrorCode: number
  partitionId: number
  leader: number
  replicas: number[]
  isr: number[]
  offlineReplicas?: number[]
  /** The leader epoch (KIP-320); absent below Metadata v7. */
  leaderEpoch?: number
  /**
   * The eligible leader replicas (KIP-966); only `admin.fetchTopicMetadata` with
   * `useDescribeTopicPartitions` reports them, and `null` when the cluster does not track them.
   */
  eligibleLeaderReplicas?: number[] | null
  /** The last known eligible leader replicas (KIP-966); reported and `null` as above. */
  lastKnownElr?: number[] | null
}

export interface IHeaders {
  [key: string]: Buffer | string | (Buffer | string)[] | undefined
}

/** Manual consumers may omit their group; subscription and group offset APIs then reject. */
export interface DirectConsumerConfig extends Omit<ConsumerConfig, 'groupId'> {
  groupId?: string
}

/** Reset options for an entire replacement manual assignment. */
export interface ConsumerAssignOptions {
  fromBeginning?: boolean
  offsetReset?: ConsumerOffsetReset
}

/** A live broker offset observation, independent of local ownership or resolved position. */
export interface ConsumerCommittedOffset {
  topic: string
  partition: number
  /** Decimal next offset, or null when no offset was committed. */
  offset: string | null
  metadata: string | null
}

export interface ConsumerConfig extends ClientTelemetryConfig {
  groupId: string
  partitionAssigners?: PartitionAssigner[]
  metadataMaxAge?: number
  /** Classic session timeout in milliseconds. Default 45000; integer 1..2147483647.
   * Must exceed heartbeatInterval and satisfy the broker's configured session bounds.
   * Cannot be set with groupProtocol: 'consumer'. */
  sessionTimeout?: number
  /**
   * The maximum time between two batches handed to your handler, in milliseconds, and the
   * rebalance timeout sent on the wire. Default 300000, matching the Java client's
   * `max.poll.interval.ms`. An integer from 1 to 2147483647; any other value throws when the
   * consumer is created. The deadline is global progress across partitions, checked on heartbeat
   * opportunities, not a separate deadline per handler; when it passes, the consumer gives up its
   * partitions and rejoins.
   */
  maxPollInterval?: number
  /**
   * @deprecated Use `maxPollInterval`. This value is still sent on the wire as the JoinGroup
   * rebalance timeout when it is the only one you set, but it never becomes your handler
   * deadline: that stays at least 300000 ms.
   */
  rebalanceTimeout?: number
  /** Classic heartbeat interval in milliseconds. Default 3000; positive integer below
   * sessionTimeout. Values above a third of the session log a warning.
   * Cannot be set with groupProtocol: 'consumer'. */
  heartbeatInterval?: number
  maxBytesPerPartition?: number
  minBytes?: number
  maxBytes?: number
  maxWaitTimeInMs?: number
  /**
   * Enable incremental Fetch sessions (KIP-227). Defaults to false.
   * Set false to preserve full sessionless Fetch requests.
   */
  fetchSessions?: boolean
  /**
   * Verify the CRC32C checksum of every record batch received and the CRC-32 of every message of
   * an old-format (magic 0 or 1) message set (Java's `check.crcs`). Default `true`. A mismatch
   * halts the partition like any corrupt batch (`consumer.partition_halted`, reason `checksum`):
   * the records before the batch or message are delivered, the other partitions keep delivering,
   * and the partition is not fetched again until `consumer.seek`. A checksum halt has no
   * `nextOffset`. A compressed old-format message is delivered whole or not at all. Set to `false`
   * to skip the check and restore the pre-3.0 behavior.
   */
  checkCrcs?: boolean
  /**
   * The most a record batch may decompress to, in bytes, for every codec. Default 1073741824
   * (1 GiB); an integer from 1 to 2147483647. A batch past it halts its partition
   * (`consumer.partition_halted`) until `consumer.seek` moves past it. Not a limit on the
   * process's memory: each concurrent fetch may decompress to about twice this much (its answer's
   * budget and one full-size turn), and decoded records add to it. The same value also sets a
   * derived ceiling of `max(1, floor(value / 512))` records per batch, checked before any record
   * is allocated; a batch can pass the byte limit and still exceed the record ceiling (it then
   * halts the partition the same way), and raising this option raises both. For sizing,
   * this option counts 512 bytes per decoded record: an allowance, not a measured cost or a
   * maximum of its heap. It also sets a header ceiling of
   * `max(1, floor(value / 256))` record headers across all records of a batch; a record whose
   * headers would cross it halts the partition with reason `count` before they are decoded. The
   * header ceiling limits how many headers a batch decodes, not their heap: key sizes, a
   * decode's temporary allocations and concurrent fetches still add to it.
   */
  maxDecompressedBatchBytes?: number
  retry?: RetryOptions & { restartOnFailure?: (err: Error) => Promise<boolean> }
  allowAutoTopicCreation?: boolean
  /**
   * Maximum unacknowledged requests per broker connection. Defaults to 5 (Java parity).
   * Pass null for unbounded (the pre-3.0 behavior).
   */
  maxInFlightRequests?: number | null
  readUncommitted?: boolean
  rackId?: string
  /** Opt-in range assignment using replica racks, balance first. Default false.
   * Sticky, cooperative-sticky and round-robin ignore this option. A Java leader may still
   * rack-match when this JS option is false. KIP-848 uses its server-side assignor.
   */
  rackAwareAssignment?: boolean
  groupInstanceId?: string
  /**
   * Which group membership protocol to use. `'classic'` (the default) is the JoinGroup/SyncGroup
   * protocol every kafkajs release has used. `'consumer'` is the KIP-848 protocol, in which the
   * coordinator computes assignments and the member reconciles them over heartbeats; it requires
   * Kafka 4.0 or newer.
   *
   * Under `'consumer'` the broker owns the session timeout and the heartbeat interval and there are
   * no client-side assigners, so setting `sessionTimeout`, `heartbeatInterval` or
   * `partitionAssigners` alongside it throws at construction.
   */
  groupProtocol?: 'classic' | 'consumer'
  /**
   * Name of the server-side assignor to request under `groupProtocol: 'consumer'`, e.g. `'uniform'`
   * or `'range'`. `null` (the default) lets the coordinator pick its first configured assignor.
   * Setting it under `groupProtocol: 'classic'` throws at construction.
   */
  groupRemoteAssignor?: string | null
  /**
   * How many prefetched batches may be in flight ahead of your handlers. **Inert in this release**:
   * `0` (the default) and `1` behave identically, and the fetch loop is exactly what it was. The
   * one-deep prefetch the option was to control did not clear the throughput bar it was designed
   * against and was withdrawn; the option is reserved so a later release can turn the prefetch on
   * without a configuration change. Values other than `0` and `1` throw at construction.
   */
  maxPrefetchBatches?: 0 | 1
}

export type PartitionAssigner = (config: {
  /** Opt-in range rack matching. Custom assigners may ignore it. */
  rackAware?: boolean
  cluster: Cluster
  groupId: string
  logger: Logger
}) => Assigner

export interface CoordinatorMetadata {
  errorCode: number
  coordinator: {
    nodeId: number
    host: string
    port: number
  }
}

export type Cluster = {
  getNodeIds(): string[]
  metadata(): Promise<BrokerMetadata>
  removeBroker(options: { host: string; port: number }): void
  addMultipleTargetTopics(topics: string[]): Promise<void>
  isConnected(): boolean
  connect(): Promise<void>
  disconnect(): Promise<void>
  refreshMetadata(): Promise<void>
  refreshMetadataIfNecessary(): Promise<void>
  addTargetTopic(topic: string): Promise<void>
  findBroker(node: { nodeId: string }): Promise<Broker>
  findControllerBroker(): Promise<Broker>
  findConnectedBroker(): Promise<Broker>
  findTopicPartitionMetadata(topic: string): PartitionMetadata[]
  findLeaderForPartitions(topic: string, partitions: number[]): { [leader: string]: number[] }
  findGroupCoordinator(group: { groupId: string }): Promise<Broker>
  findGroupCoordinatorMetadata(group: { groupId: string }): Promise<CoordinatorMetadata>
  defaultOffset(config: { fromBeginning: boolean }): number
  fetchTopicsOffset(
    topics: Array<
      {
        topic: string
        partitions: Array<{ partition: number }>
      } & XOR<{ fromBeginning: boolean }, { fromTimestamp: number }>
    >
  ): Promise<TopicOffsets[]>
}

export type Assignment = { [topic: string]: number[] }

export type GroupMember = {
  memberId: string
  memberMetadata: Buffer
  /** The member's static membership id (KIP-345), `null` for a dynamic member. */
  groupInstanceId?: string | null
}

export type GroupMemberAssignment = { memberId: string; memberAssignment: Buffer }

export type AssignerMemberAssignment = {
  memberId: string
  memberAssignment: Buffer | string | null | undefined
}

export type GroupState = {
  /**
   * The protocol name JoinGroup offers. The coordinator answers with the one it selects, and the
   * leader runs the assigner that offered it. Two assigners must not offer different names that
   * are written as the same bytes (a lone surrogate is written as U+FFFD).
   */
  name: string
  metadata: Buffer
}

export type Assigner = {
  name: string
  version: number
  /**
   * Under the cooperative protocol the leader checks the returned plan against the partitions the
   * members report owning, and refuses one that puts a partition in two assignments, or gives a
   * partition to a member that does not report owning it while another member does. To move a
   * partition, leave it out of every assignment this round: its owner sees it missing, revokes it
   * and rejoins, and the next round can assign it. Withholding, and keeping a partition with any
   * one member that reports owning it, are always allowed. When several members report owning it,
   * the assigner chooses which one keeps it; to favour the live owner, rank them by a member's
   * `generationId` when it is 0 or more (-1 means the subscription carries none) and otherwise by
   * the assigner's own userData, as the built-in `cooperative-sticky` assigner does.
   *
   * In both eager and cooperative modes the leader captures the returned value in one ascending
   * indexed pass: `assign()` must return a real `Array` of
   * `{ memberId: string, memberAssignment: Buffer | string | null | undefined }` rows (non-arrays,
   * invalid array lengths, holes or inherited slots, non-object rows, non-string `memberId`s,
   * other `memberAssignment` values, and decoded rows naming a null topic with partitions throw
   * `TypeError` before `beforeSync` and before any SyncGroup is sent). The leader checks and sends
   * its own frozen copy of the returned array and bytes. Changing them after the leader captures
   * the result has no effect.
   */
  assign(group: {
    members: GroupMember[]
    topics: string[]
    /** Sorted union; topics remains the leader's own subscription. */
    groupTopics?: string[]
    /** Authoritative when present; an absent name has no partitions. */
    groupTopicMetadata?: ReadonlyMap<string, PartitionMetadata[]>
  }): Promise<AssignerMemberAssignment[]>
  /**
   * A cooperative assigner must write the `ownedPartitions` it is given into a subscription of
   * version 1 or higher; otherwise the leader cannot see what its members own.
   */
  protocol(subscription: {
    topics: string[]
    ownedPartitions?: Array<{ topic: string; partitions: number[] }>
    generationId?: number
    rackId?: string | null
  }): GroupState
  /** Which rebalance protocols this assigner can take part in. Absent means `['eager']`. */
  supportedProtocols?(): Array<'eager' | 'cooperative'>
  /** Optional bytes for the subscription. An assigner that defines `protocol()` calls this itself. */
  subscriptionUserData?(topics: string[]): Buffer | null
  /**
   * Invoked when a classic assignment is applied. Receives `null` once for the stop of a running
   * classic consumer, including a static member that stays in the group, and when a poll-interval
   * expiry resets the generation. If a bounded close prevents the stop-time clear, it runs during
   * the next classic startup, before JoinGroup.
   */
  onAssignment?(
    assignment: {
      partitions: Array<{ topic: string; partitions: number[] }>
      userData: Buffer | null
    } | null,
    metadata: { generationId: number; groupProtocol: string | null }
  ): void
}

export interface RetryOptions {
  /**
   * Longest wait between two attempts, in ms. Default 30000; 1000 for the sends of a producer
   * when `retries` is not set, and 5000 when `retries` is set without `maxRetryTime`.
   */
  maxRetryTime?: number
  /**
   * First wait between two attempts, in ms, before the jitter. Default 300; 100 for the sends of
   * a producer when `retries` is not set.
   */
  initialRetryTime?: number
  factor?: number
  multiplier?: number
  retries?: number
  /**
   * Deadline in ms for one retried operation, from its first attempt: when the wait before the
   * next attempt would end past it, the operation rejects with `KafkaJSDeliveryTimeout`. An
   * integer from 1 to 2147483647. Producer sends and transaction retries, `commitOffsets()`, the
   * consumer group's join and sync, admin calls, and the client's connect, metadata and coordinator
   * lookups honour it. The consumer's fetch loop (with its auto-commits), the consumer-protocol
   * heartbeat backoff and position validation, which has its own fixed budget, ignore it.
   */
  maxTotalTime?: number
  restartOnFailure?: (e: Error) => Promise<boolean>
}

export interface AdminConfig extends ClientTelemetryConfig {
  retry?: RetryOptions
  /** Default end-to-end call budget, integer 1..2147483647 ms; default 60000. */
  apiTimeout?: number
}

/** Additive per-call budget; a transmitted mutation may already have been applied on timeout. */
export interface ApiTimeoutOption {
  apiTimeout?: number
}

/** Named broker timestamp specifications; unsupported versions reject before transmission. */
export type OffsetSpecName = 'maxTimestamp' | 'earliestLocal' | 'latestTiered' | 'earliestPendingUpload'

/** Per-item result for the additive admin families; legacy void/aggregate contracts stay intact. */
export interface AdminItemResult {
  errorCode: number
  error: KafkaJSError | null
  errorMessage: string | null
}

/** Topics with their partition numbers; shared by the admin APIs that select partitions. */
export type TopicPartitionList = Array<{ topic: string; partitions: number[] }>

export interface ITopicConfig {
  topic: string
  numPartitions?: number
  replicationFactor?: number
  replicaAssignment?: ReplicaAssignment[]
  configEntries?: IResourceConfigEntry[]
}

export interface ITopicPartitionConfig {
  topic: string
  count: number
  assignments?: Array<Array<number>>
}

export interface ITopicMetadata {
  /** Raw signed INT32 mask; null if not requested, unsupported, absent or -2147483648. */
  authorizedOperations?: number | null
  name: string
  partitions: PartitionMetadata[]
  /** The topic's id (KIP-516); `null` when the broker sends none, absent below Metadata v10. */
  topicId?: string | null
  /** `true` for a Kafka internal topic; absent below Metadata v1. */
  isInternal?: boolean
}

export interface ReplicaAssignment {
  partition: number
  replicas: Array<number>
}

export interface PartitionReassignment {
  topic: string
  partitionAssignment: Array<ReplicaAssignment>
}

export enum AclResourceTypes {
  UNKNOWN = 0,
  ANY = 1,
  TOPIC = 2,
  GROUP = 3,
  CLUSTER = 4,
  TRANSACTIONAL_ID = 5,
  DELEGATION_TOKEN = 6,
  USER = 7,
}

export enum ConfigResourceTypes {
  UNKNOWN = 0,
  TOPIC = 2,
  BROKER = 4,
  BROKER_LOGGER = 8,
  CLIENT_METRICS = 16,
  GROUP = 32,
}

export enum ConfigSource {
  UNKNOWN = 0,
  TOPIC_CONFIG = 1,
  DYNAMIC_BROKER_CONFIG = 2,
  DYNAMIC_DEFAULT_BROKER_CONFIG = 3,
  STATIC_BROKER_CONFIG = 4,
  DEFAULT_CONFIG = 5,
  DYNAMIC_BROKER_LOGGER_CONFIG = 6,
  CLIENT_METRICS_CONFIG = 7,
  GROUP_CONFIG = 8,
}

/** The operation of one `incrementalAlterConfigs` entry. */
export enum AlterConfigOpTypes {
  SET = 0,
  DELETE = 1,
  APPEND = 2,
  SUBTRACT = 3,
}

/** The value type DescribeConfigs reports for a config entry (v3 and later). */
export enum ConfigTypes {
  UNKNOWN = 0,
  BOOLEAN = 1,
  STRING = 2,
  INT = 3,
  SHORT = 4,
  LONG = 5,
  DOUBLE = 6,
  LIST = 7,
  CLASS = 8,
  PASSWORD = 9,
}

export enum AclPermissionTypes {
  UNKNOWN = 0,
  ANY = 1,
  DENY = 2,
  ALLOW = 3,
}

export enum AclOperationTypes {
  UNKNOWN = 0,
  ANY = 1,
  ALL = 2,
  READ = 3,
  WRITE = 4,
  CREATE = 5,
  DELETE = 6,
  ALTER = 7,
  DESCRIBE = 8,
  CLUSTER_ACTION = 9,
  DESCRIBE_CONFIGS = 10,
  ALTER_CONFIGS = 11,
  IDEMPOTENT_WRITE = 12,
}

export enum ResourcePatternTypes {
  UNKNOWN = 0,
  ANY = 1,
  MATCH = 2,
  LITERAL = 3,
  PREFIXED = 4,
}

export interface ResourceConfigQuery {
  type: ConfigResourceTypes
  name: string
  configNames?: string[]
}

export interface ConfigEntries {
  configName: string
  /** `null` for a sensitive config, and for one that has no value. */
  configValue: string | null
  isDefault: boolean
  configSource: ConfigSource
  isSensitive: boolean
  readOnly: boolean
  configSynonyms: ConfigSynonyms[]
  /** The value type the broker reports (DescribeConfigs v3 and later). */
  configType?: ConfigTypes
  /** The config's documentation; `null` unless `includeDocumentation` was asked for. */
  documentation?: string | null
}

export interface ConfigSynonyms {
  configName: string
  configValue: string | null
  configSource: ConfigSource
}

export interface DescribeConfigResponse {
  resources: {
    configEntries: ConfigEntries[]
    errorCode: number
    /** `null` when the resource has no error. */
    errorMessage: string | null
    resourceName: string
    resourceType: ConfigResourceTypes
  }[]
  /** @deprecated Never set. */
  throttleTime?: undefined
}

export interface IResourceConfigEntry {
  name: string
  value: string
}

export interface IResourceConfig {
  type: ConfigResourceTypes
  name: string
  configEntries: IResourceConfigEntry[]
}

/** One change of `incrementalAlterConfigs`; the `value` of a DELETE is ignored. */
export type IncrementalAlterConfigEntry =
  | {
      name: string
      operation:
        | AlterConfigOpTypes.SET
        | AlterConfigOpTypes.APPEND
        | AlterConfigOpTypes.SUBTRACT
      value: string
    }
  | { name: string; operation: AlterConfigOpTypes.DELETE; value?: string | null }

/** One resource of `incrementalAlterConfigs` and the changes to make to it. */
export interface IncrementalResourceConfig {
  type: ConfigResourceTypes
  /** Empty for the cluster-wide default broker config (`type: ConfigResourceTypes.BROKER`). */
  name: string
  configEntries: IncrementalAlterConfigEntry[]
}

/** One result per resource, in the order given; a failed resource sets its own `errorCode`. */
export type IncrementalAlterConfigsResult = {
  resources: Array<{
    errorCode: number
    errorMessage: string | null
    resourceType: ConfigResourceTypes
    resourceName: string
  }>
}

/** One result per member sent. */
export type RemoveMembersResult = Array<{
  memberId: string
  groupInstanceId: string | null
  errorCode: number
  /** The protocol error of this member, or `null` when it was removed. */
  error: KafkaJSProtocolError | null
}>

type ValueOf<T> = T[keyof T]

export type AdminEvents = {
  CONNECT: 'admin.connect'
  DISCONNECT: 'admin.disconnect'
  REQUEST: 'admin.network.request'
  REQUEST_TIMEOUT: 'admin.network.request_timeout'
  REQUEST_QUEUE_SIZE: 'admin.network.request_queue_size'
  AUTHENTICATION_FAILURE: 'admin.network.authentication_failure'
  TOPIC_RECREATED: 'admin.cluster.topic_recreated'
  REBOOTSTRAP: 'admin.cluster.rebootstrap'
}

export interface InstrumentationEvent<T> {
  id: number
  type: string
  timestamp: number
  payload: T
}

export type RemoveInstrumentationEventListener<T> = () => void

export type ConnectEvent = InstrumentationEvent<undefined>
export type InitializedEvent = InstrumentationEvent<undefined>
export type DisconnectEvent = InstrumentationEvent<undefined>
export type RequestEvent = InstrumentationEvent<{
  apiKey: number
  apiName: string
  apiVersion: number
  broker: string
  clientId: string
  correlationId: number
  createdAt: number
  duration: number
  pendingDuration: number
  sentAt: number
  size: number
}>
export type RequestTimeoutEvent = InstrumentationEvent<{
  apiKey: number
  apiName: string
  apiVersion: number
  broker: string
  clientId: string
  correlationId: number
  createdAt: number
  pendingDuration: number
  sentAt: number
}>
export type RequestQueueSizeEvent = InstrumentationEvent<{
  broker: string
  clientId: string
  queueSize: number
}>
export type AuthenticationFailureEvent = InstrumentationEvent<{
  broker: string
  mechanism: string
  errorMessage: string
}>
export type LockTimeoutEvent = InstrumentationEvent<{
  description: string
  waiting: number
  timeout: number
}>
export type TopicRecreatedEvent = InstrumentationEvent<{
  topic: string
  previousTopicId: string
  topicId: string
}>
export type RebootstrapEvent = InstrumentationEvent<{
  reason: 'timeout' | 'required' | 'all-brokers-unavailable'
}>

export type SeekEntry = PartitionOffset

export type FetchOffsetsPartition = PartitionOffset & { metadata: string | null }
export interface Acl {
  principal: string
  host: string
  operation: AclOperationTypes
  permissionType: AclPermissionTypes
}

export interface AclResource {
  resourceType: AclResourceTypes
  resourceName: string
  resourcePatternType: ResourcePatternTypes
}

export type AclEntry = Acl & AclResource

export type DescribeAclResource = AclResource & {
  acls: Acl[]
}

export interface DescribeAclResponse {
  /** @deprecated Never set. */
  throttleTime?: undefined
  /** @deprecated Never set. */
  errorCode?: undefined
  /** @deprecated Never set. */
  errorMessage?: undefined
  resources: DescribeAclResource[]
}

export interface AclFilter {
  resourceType: AclResourceTypes
  resourceName?: string
  resourcePatternType: ResourcePatternTypes
  principal?: string
  host?: string
  operation: AclOperationTypes
  permissionType: AclPermissionTypes
}

export interface MatchingAcl {
  errorCode: number
  errorMessage?: string | null
  resourceType: AclResourceTypes
  resourceName: string
  resourcePatternType: ResourcePatternTypes
  principal: string
  host: string
  operation: AclOperationTypes
  permissionType: AclPermissionTypes
}

export interface DeleteAclFilterResponses {
  errorCode: number
  errorMessage?: string | null
  matchingAcls: MatchingAcl[]
}

export interface DeleteAclResponse {
  /** @deprecated Never set. */
  throttleTime?: undefined
  filterResponses: DeleteAclFilterResponses[]
}

export interface ListPartitionReassignmentsResponse {
  topics: OngoingTopicReassignment[]
}

export interface OngoingTopicReassignment {
  name: string
  partitions: OngoingPartitionReassignment[]
}

export interface OngoingPartitionReassignment {
  partition: number
  replicas: number[]
  addingReplicas: number[]
  removingReplicas: number[]
}

/** Producer state observed on a partition replica; int64 fields are decimal strings. */
export interface TransactionProducerState {
  producerId: string
  producerEpoch: number
  lastSequence: number
  lastTimestamp: string
  coordinatorEpoch: number
  currentTxnStartOffset: string
}
/** One transaction coordinator's description, including broker sentinels on failed items. */
export interface TransactionDescription extends AdminItemResult {
  transactionalId: string
  state: string
  timeoutMs: number
  startTimeMs: string
  producerId: string
  producerEpoch: number
  topics: TopicPartitionList
}

export type Admin = ClientTelemetry & {
  /** Describes partition leaders or one named replica; errors are partition data.
   * @param options unique topicPartitions and optional brokerId
   * @returns topic results with lossless int64 producer state
   * @throws invalid input, capability, malformed identity or apiTimeout
   */
  describeProducers(options: { topicPartitions: TopicPartitionList; brokerId?: number } & ApiTimeoutOption): Promise<Array<{
    topic: string
    partitions: Array<{ partition: number; activeProducers: TransactionProducerState[] } & AdminItemResult>
  }>>
  /** Describes ids batched per transaction coordinator; completed items are never retried.
   * @param options unique nonempty transactionalIds
   * @returns caller-ordered descriptions with per-id errors
   * @throws invalid input, capability, malformed identity or apiTimeout
   */
  describeTransactions(options: { transactionalIds: string[] } & ApiTimeoutOption): Promise<TransactionDescription[]>
  /** Lists every broker sequentially, failing the whole call if a broker fails.
   * @param options optional filters; pattern is a broker RE2 string, meaningful pattern needs v2
   * @returns combined transactions and unknown state names
   * @throws invalid filter, unavailable capability, broker error or apiTimeout
   */
  listTransactions(options?: {
    states?: string[]
    producerIds?: Array<string | number>
    durationFilter?: number
    transactionalIdPattern?: string
  } & ApiTimeoutOption): Promise<{ transactions: Array<{ transactionalId: string; producerId: string; state: string }>; unknownStateFilters: string[] }>
  /** Writes one abort marker to the leader; an expired call can have applied remotely.
   * @param options exact producer/topic/partition identity and epochs
   * @returns completion without an item-result object
   * @throws invalid input, capability, marker identity, terminal protocol or apiTimeout
   */
  abortTransaction(options: { topic: string; partition: number; producerId: string | number; producerEpoch: number; coordinatorEpoch: number } & ApiTimeoutOption): Promise<void>
  /** Fences ids with InitProducerId's minus-one sentinels; existing producer objects are independent.
   * @param options ids and transactionTimeout integer ms, default 60000
   * @returns per-id producerId/epoch, or null on unresolved local failure
   * @throws invalid input, capability or apiTimeout
   */
  fenceProducers(options: { transactionalIds: string[]; transactionTimeout?: number } & ApiTimeoutOption): Promise<Array<{ transactionalId: string; producerId: string | null; producerEpoch: number | null } & AdminItemResult>>

  connect(): Promise<void>
  /**
   * Drains admitted calls naturally, or forces their captured lifecycle closed at the deadline.
   * Concurrent calls share the first valid deadline and cleanup. Invalid object timeouts reject
   * before mutation; legacy non-object callback arguments are ignored at runtime.
   * @param options timeout in milliseconds, an integer from 0 through 2147483647
   * @returns shared cleanup; call connect() explicitly to resume operations afterwards
   * @throws KafkaJSInvalidConfigurationError for an invalid object timeout
   * @throws Error when natural transport cleanup fails
   */
  disconnect(options?: { timeout?: number }): Promise<void>
  disconnect(): Promise<void>
  listTopics(options?: ApiTimeoutOption): Promise<string[]>
listTopics(): Promise<string[]>
  createTopics(options: ({
    validateOnly?: boolean
    waitForLeaders?: boolean
    timeout?: number
    topics: ITopicConfig[]
  }) & ApiTimeoutOption): Promise<boolean>
  deleteTopics(options: ({ topics: string[]; topicIds?: never } | { topicIds: string[]; topics?: never }) & { timeout?: number } & ApiTimeoutOption): Promise<void>
  createPartitions(options: ({
    validateOnly?: boolean
    timeout?: number
    topicPartitions: ITopicPartitionConfig[]
  }) & ApiTimeoutOption): Promise<void>
  /**
   * With `useDescribeTopicPartitions` and at least one topic the topics are read through
   * DescribeTopicPartitions (KIP-966); without topics, or on a broker that lacks the API, through
   * Metadata, which lists every topic when none is named.
   */
  fetchTopicMetadata(options?: ({
    topics?: string[]
    useDescribeTopicPartitions?: boolean
    includeTopicAuthorizedOperations?: boolean
  }) & ApiTimeoutOption): Promise<{ topics: Array<ITopicMetadata> }>
  deleteOffsets(options: { groupId: string; topics: Array<{topic: string; partitions: number[]}> } & ApiTimeoutOption): Promise<{
    topics: Array<{topic: string; partitions: Array<{partition: number} & AdminItemResult>}>
  }>
  fetchOffsetsForGroups(options: {
    groups: Array<{groupId: string; topics?: Array<{topic: string; partitions?: number[]}>}>
    requireStable?: boolean
  } & ApiTimeoutOption): Promise<Array<{
    groupId: string
    topics: Array<{topic: string; partitions: Array<{partition: number; offset: string; metadata: string | null; leaderEpoch: number | null} & AdminItemResult>}>
  } & AdminItemResult>>
  fetchOffsets(options: ({
    groupId: string
    topics?: string[]
    resolveOffsets?: boolean
    requireStable?: boolean
  }) & ApiTimeoutOption): Promise<Array<{ topic: string; partitions: FetchOffsetsPartition[] }>>
  describeLogDirs(options?: { brokers?: number[]; topicPartitions?: Array<{topic:string;partitions:number[]}> | null } & ApiTimeoutOption): Promise<Array<{
    brokerId:number; errorCode:number; error:KafkaJSError|null; errorMessage:string|null
    logDirs:Array<{path:string;totalBytes:string|null;usableBytes:string|null;isCordoned:boolean|null;topics:Array<{topic:string;partitions:Array<{partition:number;size:string;offsetLag:string;isFuture:boolean}>}>} & AdminItemResult>
  }>>
  alterReplicaLogDirs(options:{replicas:Array<{topic:string;partition:number;brokerId:number;logDir:string}>} & ApiTimeoutOption):Promise<Array<{topic:string;partition:number;brokerId:number} & AdminItemResult>>
  describeReplicaLogDirs(options:{replicas:Array<{topic:string;partition:number;brokerId:number}>} & ApiTimeoutOption):Promise<Array<{topic:string;partition:number;brokerId:number;currentLogDir:string|null;futureLogDir:string|null;currentOffsetLag:string|null;futureOffsetLag:string|null} & AdminItemResult>>
  fetchTopicOffsets(topic: string, options?: ApiTimeoutOption & { isolationLevel?: 'read_committed' | 'read_uncommitted' }): Promise<Array<SeekEntry & { high: string; low: string }>>
fetchTopicOffsets(topic: string): Promise<Array<SeekEntry & { high: string; low: string }>>
  /** `timestamp` is milliseconds, a decimal string of milliseconds, or a named offset spec. */
  fetchTopicOffsetsByTimestamp(topic: string, timestamp?: number | OffsetSpecName | `${number}`, options?: ApiTimeoutOption & { isolationLevel?: 'read_committed' | 'read_uncommitted' }): Promise<Array<SeekEntry>>
fetchTopicOffsetsByTimestamp(topic: string, timestamp?: number): Promise<Array<SeekEntry>>
  /** Elects preferred or unclean leaders. The request is sent once; each partition's answer is final. */
  electLeaders(
    options?: {
      electionType?: 'preferred' | 'unclean'
      topicPartitions?: TopicPartitionList | null
    } & ApiTimeoutOption,
  ): Promise<Array<{ topic: string; partitions: Array<{ partition: number } & AdminItemResult> }>>
  /** Reads fresh supported/finalized features, preserving the epoch as a decimal string. */
  describeFeatures(options?: { brokerId?: number } & ApiTimeoutOption): Promise<{
    supportedFeatures: Record<string, { minVersion: number; maxVersion: number }>
    finalizedFeatures: Record<string, { minVersionLevel: number; maxVersionLevel: number }>
    finalizedFeaturesEpoch: string | null
  }>
  /** Updates or validates features. Errors on individual features remain data. */
  updateFeatures(
    options: {
      features: Array<{
        name: string
        maxVersionLevel: number
        upgradeType?: 'upgrade' | 'safe-downgrade' | 'unsafe-downgrade'
      }>
      validateOnly?: boolean
    } & ApiTimeoutOption,
  ): Promise<Array<{ feature: string } & AdminItemResult>>
  /** Lists resource identities; exactly CLIENT_METRICS is an explicit v0 filter equivalent. */
  listConfigResources(
    options?: { resourceTypes?: ConfigResourceTypes[] } & ApiTimeoutOption,
  ): Promise<{ resources: Array<{ type: ConfigResourceTypes; name: string }> }>
  /**
   * Unregisters a controller (KIP-1312). Evolving; requires Kafka 4.4 or newer. Rejects with
   * `KafkaJSServerDoesNotSupportApiKey` when no known broker offers the request and with a typed
   * protocol error such as `CONTROLLER_ID_NOT_REGISTERED` when the broker refuses it.
   */
  unregisterController(options: { controllerId: number } & ApiTimeoutOption): Promise<void>
  /** Flags opt into DescribeCluster; no flag keeps the legacy Metadata request. */
  describeCluster(
    options?: {
      includeAuthorizedOperations?: boolean
      includeFencedBrokers?: boolean
    } & ApiTimeoutOption,
  ): Promise<{
    brokers: Array<{ nodeId: number; host: string; port: number; fenced?: boolean }>
    controller: number | null
    clusterId: string
    authorizedOperations?: number | null
  }>
  describeCluster(options?: ApiTimeoutOption): Promise<{
    brokers: Array<{ nodeId: number; host: string; port: number }>
    controller: number | null
    clusterId: string
  }>
describeCluster(): Promise<{
    brokers: Array<{ nodeId: number; host: string; port: number }>
    controller: number | null
    clusterId: string
  }>
  setOffsets(options: ({ groupId: string; topic: string; partitions: SeekEntry[] }) & ApiTimeoutOption): Promise<void>
  resetOffsets(options: ({ groupId: string; topic: string; earliest?: boolean }) & ApiTimeoutOption): Promise<void>
  describeConfigs(configs: ({
    resources: ResourceConfigQuery[]
    includeSynonyms?: boolean
    /** Ask for each entry's `documentation`; sent from DescribeConfigs v3. */
    includeDocumentation?: boolean
  }) & ApiTimeoutOption): Promise<DescribeConfigResponse>
  alterConfigs(configs: ({ validateOnly?: boolean; resources: IResourceConfig[] }) & ApiTimeoutOption): Promise<{
    resources: Array<{ resourceType: number; resourceName: string; errorCode: number; errorMessage: string | null }>
  }>
  /**
   * A failed resource is a result with its own `errorCode`, not an error; `NOT_CONTROLLER` is
   * retried only with `validateOnly: true`. An invalid argument throws `KafkaJSNonRetriableError` before anything is sent.
   */
  incrementalAlterConfigs(configs: ({
    validateOnly?: boolean
    resources: IncrementalResourceConfig[]
  }) & ApiTimeoutOption): Promise<IncrementalAlterConfigsResult>
  listGroups(options?: (ListGroupsOptions) & ApiTimeoutOption): Promise<{ groups: GroupOverview[] }>
  deleteGroups(groupIds: string[], options?: ApiTimeoutOption): Promise<DeleteGroupsResult[]>
deleteGroups(groupIds: string[]): Promise<DeleteGroupsResult[]>
  /**
   * Describes share groups, one request per group coordinator, rows in the order of `groupIds`.
   * A group's own failure is its `errorCode`/`errorMessage`, never a throw; an unsupported API
   * rejects with `KafkaJSShareGroupsNotSupportedError`.
   */
  describeShareGroups(groupIds: string[], options?: ApiTimeoutOption & { includeAuthorizedOperations?: boolean }): Promise<{ groups: ShareGroupDescription[] }>
  /** Without `topics`, every topic the group has offsets for. A group-level error throws; a partition's error is data. */
  listShareGroupOffsets(options: {
    groupId: string
    topics?: Array<{ topic: string; partitions: number[] }>
  } & ApiTimeoutOption): Promise<ShareGroupTopicOffsets[]>
  /** Only for a group with no members. Offsets are exact decimal strings. A group-level error throws; a partition's error is data. */
  alterShareGroupOffsets(options: {
    groupId: string
    topics: Array<{ topic: string; partitions: Array<{ partition: number; offset: string }> }>
  } & ApiTimeoutOption): Promise<ShareGroupAlterOffsetsResult[]>
  /** The group must not be subscribed to the topics. A group-level error throws; a topic's error is data. */
  deleteShareGroupOffsets(options: {
    groupId: string
    topics: string[]
  } & ApiTimeoutOption): Promise<ShareGroupDeleteOffsetsResult[]>
  /** Without `members`, removes every member `describeGroups` reports. */
  removeMembersFromConsumerGroup(options: ({
    groupId: string
    members?: Array<{ groupInstanceId: string }>
    reason?: string | null
  }) & ApiTimeoutOption): Promise<RemoveMembersResult>
  describeGroups(groupIds: string[], options?: ApiTimeoutOption & { includeAuthorizedOperations?: boolean }): Promise<GroupDescriptions>
describeGroups(groupIds: string[]): Promise<GroupDescriptions>
  describeAcls(options: (AclFilter) & ApiTimeoutOption): Promise<DescribeAclResponse>
  deleteAcls(options: ({ filters: AclFilter[] }) & ApiTimeoutOption): Promise<DeleteAclResponse>
  createAcls(options: ({ acl: AclEntry[] }) & ApiTimeoutOption): Promise<boolean>
  deleteTopicRecords(options: ({ topic: string; partitions: SeekEntry[] }) & ApiTimeoutOption): Promise<void>
  alterPartitionReassignments(request: ({
    topics: PartitionReassignment[]
    timeout?: number
    allowReplicationFactorChange?: boolean
  }) & ApiTimeoutOption): Promise<void>
  listPartitionReassignments(request: ({
    topics?: TopicPartitions[] | null
    timeout?: number
  }) & ApiTimeoutOption): Promise<ListPartitionReassignmentsResponse>
  /** Security administration; apiTimeout inherits the original call budget.
   * @param options validated filters or mutation inputs; credentials are never logged
   * @returns the documented token, item results or quota entities
   * @throws typed validation, capability, call-level broker or deadline error
   */
  describeClientQuotas(options: { components: Array<{ entityType: 'user' | 'client-id' | 'ip' } & ({ matchType: 'exact'; match: string } | { matchType: 'default' | 'any'; match?: undefined })>; strict?: boolean } & ApiTimeoutOption): Promise<Array<{
    entity: Array<{ entityType: string; entityName: string | null }>; values: Record<string, number>
  }>>
  /** Security administration; apiTimeout inherits the original call budget.
   * @param options validated filters or mutation inputs; credentials are never logged
   * @returns the documented token, item results or quota entities
   * @throws typed validation, capability, call-level broker or deadline error
   */
  alterClientQuotas(options: {
    entries: Array<{ entity: Array<{ entityType: 'user' | 'client-id' | 'ip'; entityName: string | null }>; ops: QuotaOperation[] }>
    validateOnly?: boolean
  } & ApiTimeoutOption): Promise<Array<{ entity: Array<{ entityType: string; entityName: string | null }> } & AdminItemResult>>
  /** Security administration; apiTimeout inherits the original call budget.
   * @param options validated filters or mutation inputs; credentials are never logged
   * @returns the documented token, item results or quota entities
   * @throws typed validation, capability, call-level broker or deadline error
   */
  describeUserScramCredentials(options?: { users?: string[] | null } & ApiTimeoutOption): Promise<Array<{ user: string; credentials: Array<{ mechanism: 'SCRAM-SHA-256' | 'SCRAM-SHA-512'; iterations: number }> } & AdminItemResult>>
  /** Security administration; apiTimeout inherits the original call budget.
   * @param options validated filters or mutation inputs; credentials are never logged
   * @returns the documented token, item results or quota entities
   * @throws typed validation, capability, call-level broker or deadline error
   */
  alterUserScramCredentials(options: {
    upsertions?: Array<{ user: string; mechanism: 'SCRAM-SHA-256' | 'SCRAM-SHA-512'; iterations: number; password: string; salt?: Buffer }>
    deletions?: Array<{ user: string; mechanism: 'SCRAM-SHA-256' | 'SCRAM-SHA-512' }>
  } & ApiTimeoutOption): Promise<Array<{ user: string } & AdminItemResult>>
  /** Security administration; apiTimeout inherits the original call budget.
   * @param options validated filters or mutation inputs; credentials are never logged
   * @returns the documented token, item results or quota entities
   * @throws typed validation, capability, call-level broker or deadline error
   */
  createDelegationToken(options?: { renewers?: Array<{ principalType: string; principalName: string }>; maxLifetimeMs?: number | string; owner?: { principalType: string; principalName: string } } & ApiTimeoutOption): Promise<DelegationToken>
  /** Security administration; apiTimeout inherits the original call budget.
   * @param options validated filters or mutation inputs; credentials are never logged
   * @returns the documented token, item results or quota entities
   * @throws typed validation, capability, call-level broker or deadline error
   */
  renewDelegationToken(options: { hmac: Buffer; renewPeriodMs?: number | string } & ApiTimeoutOption): Promise<{ expiryTimestampMs: string }>
  /** Security administration; apiTimeout inherits the original call budget.
   * @param options validated filters or mutation inputs; credentials are never logged
   * @returns the documented token, item results or quota entities
   * @throws typed validation, capability, call-level broker or deadline error
   */
  expireDelegationToken(options: { hmac: Buffer; expiryTimePeriodMs?: number | string } & ApiTimeoutOption): Promise<{ expiryTimestampMs: string }>
  /** Security administration; apiTimeout inherits the original call budget.
   * @param options validated filters or mutation inputs; credentials are never logged
   * @returns the documented token, item results or quota entities
   * @throws typed validation, capability, call-level broker or deadline error
   */
  describeDelegationToken(options?: { owners?: Array<{ principalType: string; principalName: string }> } & ApiTimeoutOption): Promise<DelegationToken[]>
  logger(): Logger
  on(
    eventName: AdminEvents['CONNECT'],
    listener: (event: ConnectEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: AdminEvents['DISCONNECT'],
    listener: (event: DisconnectEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: AdminEvents['REQUEST'],
    listener: (event: RequestEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: AdminEvents['REQUEST_QUEUE_SIZE'],
    listener: (event: RequestQueueSizeEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: AdminEvents['REQUEST_TIMEOUT'],
    listener: (event: RequestTimeoutEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: AdminEvents['AUTHENTICATION_FAILURE'],
    listener: (event: AuthenticationFailureEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: AdminEvents['TOPIC_RECREATED'],
    listener: (event: TopicRecreatedEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: AdminEvents['REBOOTSTRAP'],
    listener: (event: RebootstrapEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ValueOf<AdminEvents>,
    listener: (event: InstrumentationEvent<any>) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  readonly events: AdminEvents
}

export const PartitionAssigners: {
  roundRobin: PartitionAssigner
  range: PartitionAssigner
  sticky: PartitionAssigner
  cooperativeSticky: PartitionAssigner
}

export interface ISerializer<TIn, TOut = TIn> {
  encode(value: TIn): Buffer
  decode(buffer: Buffer): TOut | null
}

/**
 * What `AssignerProtocol.MemberMetadata.encode` accepts. `userData: null` writes the wire null
 * sentinel; omitting it, or passing `undefined`, writes an empty byte string. The wire format is
 * positional, so the `version` decides which of the optional fields are written, each omitted
 * value taking its Kafka default.
 */
export type MemberMetadataInput = {
  version: number
  topics: string[]
  userData?: Buffer | null
  ownedPartitions?: Array<{ topic: string; partitions: number[] }>
  generationId?: number
  rackId?: string | null
}

/** What `AssignerProtocol.MemberMetadata.decode` returns. `userData` is `null` when the member sent none. */
export type MemberMetadata = {
  version: number
  topics: string[]
  userData: Buffer | null
  ownedPartitions?: Array<{ topic: string; partitions: number[] }>
  generationId?: number
  rackId?: string | null
}

/** What `AssignerProtocol.MemberAssignment.decode` returns. `userData` is `null` when the member sent none. */
export type MemberAssignment = {
  version: number
  assignment: Assignment
  userData: Buffer | null
}

/** What `AssignerProtocol.MemberAssignment.encode` accepts. Omitting `userData` writes an empty byte string; `null` writes the wire null. */
export type MemberAssignmentInput = {
  version: number
  assignment: Assignment
  userData?: Buffer | null
}

export const AssignerProtocol: {
  MemberMetadata: ISerializer<MemberMetadataInput, MemberMetadata>
  MemberAssignment: ISerializer<MemberAssignmentInput, MemberAssignment>
}

export enum logLevel {
  NOTHING = 0,
  ERROR = 1,
  WARN = 2,
  INFO = 4,
  DEBUG = 5,
}

export interface LogEntry {
  /** `undefined` for the root logger; a namespaced logger sets it. */
  namespace: string | undefined
  level: logLevel
  label: string
  log: LoggerEntryContent
}

export interface LoggerEntryContent {
  readonly timestamp: string
  readonly message: string
  [key: string]: any
}

export type logCreator = (logLevel: logLevel) => (entry: LogEntry) => void

export type Logger = {
  info: (message: string, extra?: object) => void
  error: (message: string, extra?: object) => void
  warn: (message: string, extra?: object) => void
  debug: (message: string, extra?: object) => void

  namespace: (namespace: string, logLevel?: logLevel) => Logger
  setLogLevel: (logLevel: logLevel) => void
}

export interface BrokerMetadata {
  brokers: Array<{ nodeId: number; host: string; port: number; rack?: string }>
  topicMetadata: Array<{
    topicErrorCode: number
    topic: string
    partitionMetadata: PartitionMetadata[]
  }>
}

export interface ApiVersions {
  [apiKey: number]: {
    minVersion: number
    maxVersion: number
  }
}

/** The topic and partition a page resumes from. */
export type DescribeTopicPartitionsCursor = { topicName: string; partitionIndex: number }

/** One partition of a DescribeTopicPartitions page. */
export type DescribeTopicPartitionsPartition = {
  errorCode: number
  partitionIndex: number
  leaderId: number
  leaderEpoch: number
  replicaNodes: number[]
  isrNodes: number[]
  /** `null` when the cluster does not track eligible leader replicas, `[]` when none is eligible. */
  eligibleLeaderReplicas: number[] | null
  lastKnownElr: number[] | null
  offlineReplicas: number[]
}

/** One topic of a DescribeTopicPartitions page; one the broker cannot describe sets `errorCode`. */
export type DescribeTopicPartitionsTopic = {
  errorCode: number
  name: string | null
  /** `null` for a topic the broker cannot describe (the all-zero id). */
  topicId: string | null
  isInternal: boolean
  partitions: DescribeTopicPartitionsPartition[]
  topicAuthorizedOperations: number
}

/** One member of a batch `leaveGroup`. */
export type LeaveGroupMember = {
  /** Empty to name a static member by its instance id alone. */
  memberId: string
  groupInstanceId?: string | null
  reason?: string | null
}

export type Broker = {
  /** Sends compact producer diagnostics to this replica. @param options wire topics @returns partition rows @throws capability, wire or deadline failure. */
  describeProducers(options: { topics: TopicPartitionList }): Promise<{
    throttleTime: number; clientSideThrottleTime: number
    topics: Array<{ topic: string; partitions: Array<{ partition: number; errorCode: number; errorMessage: string | null; activeProducers: TransactionProducerState[] }> }>
  }>
  /** Describes transaction ids on this coordinator. @param options ids @returns raw rows @throws wire or capability failure. */
  describeTransactions(options: { transactionalIds: string[] }): Promise<{
    throttleTime: number; clientSideThrottleTime: number
    transactions: Array<Omit<TransactionDescription, 'error' | 'errorMessage'>>
  }>
  /** Lists this broker, refusing unsupported meaningful filters. @param options filters @returns raw aggregate @throws broker or capability failure. */
  listTransactions(options: { states: string[]; producerIds: string[]; durationFilter: string; transactionalIdPattern: string | null }): Promise<{
    throttleTime: number; clientSideThrottleTime: number; errorCode: number
    transactions: Array<{ transactionalId: string; producerId: string; state: string }>; unknownStateFilters: string[]
  }>
  /** Writes explicit markers to this broker. @param options marker fields @returns raw marker rows @throws capability or wire failure. */
  writeTxnMarkers(options: { markers: Array<{ producerId: string; producerEpoch: number; transactionResult: boolean; topics: TopicPartitionList; coordinatorEpoch: number; transactionVersion?: number }> }): Promise<{
    markers: Array<{ producerId: string; topics: Array<{ topic: string; partitions: Array<{ partition: number; errorCode: number }> }> }>
  }>

  /**
   * The finalized features of the ApiVersions response the broker's current versions came from;
   * `{}` before the first negotiation.
   */
  finalizedFeatures: { [name: string]: { minVersionLevel: number; maxVersionLevel: number } }
  /** The epoch `finalizedFeatures` were finalized at; -1 when the broker sent none. */
  finalizedFeaturesEpoch: number
  isConnected(): boolean
  connect(): Promise<void>
  disconnect(): Promise<void>
  apiVersions(): Promise<ApiVersions>
  metadata(topics: string[]): Promise<BrokerMetadata>
  describeGroups: (options: { groupIds: string[] }) => Promise<any>
  offsetCommit(request: {
    groupId: string
    groupGenerationId: number
    memberId: string
    groupInstanceId?: string | null
    retentionTime?: number
    topics: Array<{
      topic: string
      /** When every entry has one the request is keyed by id and may go out at OffsetCommit v10. */
      topicId?: string | null
      partitions: Array<PartitionOffset & { leaderEpoch?: number }>
    }>
  }): Promise<any>
  offsetFetch(request: {
    groupId: string
    /** An entry may carry `topicId`; the request is keyed by id when every entry does. */
    topics: Array<TopicOffsets & { topicId?: string | null }>
    memberId?: string | null
    memberEpoch?: number
    /** Hold back offsets with a transactional commit pending (KIP-447); default false. */
    requireStable?: boolean
  }): Promise<{
    responses: TopicOffsets[]
  }>
  fetch(request: {
    replicaId?: number
    isolationLevel?: number
    maxWaitTime?: number
    minBytes?: number
    maxBytes?: number
    topics: Array<{
      topic: string
      partitions: Array<{
        partition: number
        fetchOffset: string
        maxBytes: number
        currentLeaderEpoch?: number
      }>
    }>
    topicIds?: Map<string, string>
    maxVersion?: number
    rackId?: string
    checkCrcs?: boolean
    maxDecompressedBatchBytes?: number
  }): Promise<any>
  produce(request: {
    topicData: Array<{
      topic: string
      partitions: Array<{ partition: number; firstSequence?: number; messages: Message[] }>
    }>
    topicIds?: Map<string, string>
    maxVersion?: number
    transactionalId?: string
    producerId?: number | string
    producerEpoch?: number
    acks?: number
    timeout?: number
    compression?: CompressionTypes
    /** Optional codec level for this Produce request. */
    compressionLevel?: number
    /**
     * With a `transactionalId`: 2 sends Produce v12, which adds the partition itself (KIP-890). A
     * request that would go out below v12, for want of a broker offer or under a lower
     * `maxVersion`, rejects with `KafkaJSServerDoesNotSupportApiKey` and sends nothing.
     */
    transactionVersion?: 1 | 2
  }): Promise<any>
  /**
   * InitProducerId; on a re-initialization (KIP-360) pass the producer id and epoch held, which
   * default to -1 for a first one.
   */
  initProducerId(request: {
    transactionalId?: string | null
    /** In ms; 5000 when omitted. */
    transactionTimeout?: number
    producerId?: number | string
    producerEpoch?: number
  }): Promise<{ errorCode: number; producerId: string; producerEpoch: number }>
  /**
   * EndTxn; under transaction version 2 the response carries the bumped producer id and epoch
   * (-1 and -1 when the coordinator has no pair to report).
   */
  endTxn(request: {
    transactionalId: string
    producerId: number | string
    producerEpoch: number
    transactionResult: boolean
    transactionVersion?: 1 | 2
  }): Promise<{ errorCode: number; producerId?: string; producerEpoch?: number }>
  /**
   * TxnOffsetCommit; the consumer's generation, member id and group instance id let the group
   * coordinator fence a stale member (KIP-447), and default to an unfenced commit.
   */
  txnOffsetCommit(request: {
    transactionalId: string
    groupId: string
    producerId: number | string
    producerEpoch: number
    topics: TransactionOffsets['topics']
    generationId?: number
    memberId?: string
    groupInstanceId?: string | null
    transactionVersion?: 1 | 2
  }): Promise<any>
  alterPartitionReassignments(request: {
    topics: PartitionReassignment[]
    timeout?: number
    allowReplicationFactorChange?: boolean
  }): Promise<any>
  listPartitionReassignments(request: {
    topics?: TopicPartitions[] | null
    timeout?: number
  }): Promise<ListPartitionReassignmentsResponse & { throttleTime: number; clientSideThrottleTime: number; errorCode: number }>
  /** `includeDocumentation` is sent from DescribeConfigs v3 and ignored by older versions. */
  describeConfigs(request: {
    resources: ResourceConfigQuery[]
    includeSynonyms?: boolean
    includeDocumentation?: boolean
  }): Promise<any>
  /** A failed resource is a result with its own `errorCode`, not an error. */
  incrementalAlterConfigs(request: {
    resources: IncrementalResourceConfig[]
    validateOnly?: boolean
  }): Promise<
    IncrementalAlterConfigsResult & { throttleTime: number; clientSideThrottleTime: number }
  >
  /** One page; resume from `nextCursor`, which is `null` after the last page. */
  describeTopicPartitions(request: {
    topics: string[]
    responsePartitionLimit?: number
    cursor?: DescribeTopicPartitionsCursor | null
  }): Promise<{
    throttleTime: number
    clientSideThrottleTime: number
    topics: DescribeTopicPartitionsTopic[]
    nextCursor: DescribeTopicPartitionsCursor | null
  }>
  /**
   * One member, which throws that member's error, or `members`, which reports each member's own
   * `errorCode` and throws only for a top-level error. Kafka 4.x answers LeaveGroup v3 or later,
   * which carries `members`.
   */
  leaveGroup(
    request:
      | {
          groupId: string
          memberId?: string
          groupInstanceId?: string | null
          reason?: string | null
          members?: undefined
        }
      | { groupId: string; members: LeaveGroupMember[] }
  ): Promise<{
    throttleTime: number
    clientSideThrottleTime: number
    errorCode: number
    members: Array<{ memberId: string; groupInstanceId: string | null; errorCode: number }>
  }>
  /** The leader sends every member's assignment; each member receives its own. */
  syncGroup(request: {
    groupId: string
    generationId: number
    memberId: string
    groupInstanceId?: string | null
    groupAssignment: Array<{ memberId: string; memberAssignment: Buffer }>
    /** The request goes out at SyncGroup v5 only when both are given, and at v4 otherwise. */
    protocolType?: string | null
    protocolName?: string | null
    sessionTimeout?: number
    rebalanceTimeout?: number
  }): Promise<any>
  offsetForLeaderEpoch(request: {
    topics: Array<{
      topic: string
      partitions: Array<{
        partition: number
        currentLeaderEpoch?: number
        leaderEpoch: number
      }>
    }>
  }): Promise<{
    throttleTime: number
    clientSideThrottleTime: number
    topics: Array<{
      topic: string
      partitions: Array<{
        errorCode: number
        partition: number
        leaderEpoch: number
        endOffset: string
      }>
    }>
  }>
}

interface MessageSetEntry {
  key: Buffer | null
  value: Buffer | null
  timestamp: string
  attributes: number
  offset: string
  size: number
  headers?: never
}

interface RecordBatchEntry {
  key: Buffer | null
  value: Buffer | null
  timestamp: string
  attributes: number
  offset: string
  headers: IHeaders
  size?: never
}

/**
 * A consumed message. Its `key`, `value` and header `Buffer`s are zero-copy views of the Fetch
 * response or decompressed batch; copy them with `Buffer.from(...)` to keep them past the handler.
 */
export type KafkaMessage = MessageSetEntry | RecordBatchEntry

/**
 * A send's options are read once, when `send()` is called, and converted before anything is
 * queued: `acks` and `timeout` once, `compression` twice (the number hint gives the batch header
 * bits, the string hint the registry key). A value that does not convert to a valid one rejects
 * the call with `KafkaJSInvalidConfigurationError`. A refused send admits no records and makes no
 * producer state changes of its own, preserving any state change made by a caller getter or
 * conversion (such as closing the producer or ending the transaction).
 */
export interface ProducerRecord {
  topic: string
  messages: Message[]
  /**
   * -1 (all in-sync replicas, the default), 1 (the leader) or 0 (none: resolves once written).
   * Only an exact zero means none; any other number must truncate toward zero to -1 or 1. A value
   * that converts to -1 keeps idempotence on.
   */
  acks?: number
  /** Broker wait in ms, -2147483648 to 2147483647; omitted, the broker default of 30000. */
  timeout?: number
  /**
   * The codec, looked up in `CompressionCodecs` at the call and kept for this send: at the key the
   * value converts to and, only when that key is not the text of its batch header bits, again at
   * the bits. None when omitted or 0, or when the header bits are 0 and the key is `'0'` with no
   * callable codec registered under it; otherwise the codec of the key must be the codec of the
   * header bits (1 to 4), an alias registered as that same function included.
   */
  compression?: CompressionTypes
}

export type RecordMetadata = {
  topicName: string
  partition: number
  errorCode: number
  offset?: string
  timestamp?: string
  baseOffset?: string
  logAppendTime?: string
  logStartOffset?: string
}

export interface TopicMessages {
  topic: string
  messages: Message[]
}

/** The options of `sendBatch()`, read and converted once as `ProducerRecord`'s are. */
export interface ProducerBatch {
  /** As `ProducerRecord.acks`. */
  acks?: number
  /** As `ProducerRecord.timeout`. */
  timeout?: number
  /** As `ProducerRecord.compression`. */
  compression?: CompressionTypes
  topicMessages?: TopicMessages[]
}

export interface PartitionOffset {
  partition: number
  offset: string
}

export interface TopicOffsets {
  topic: string
  partitions: PartitionOffset[]
}

export interface Offsets {
  topics: TopicOffsets[]
}

type Sender = {
  /**
   * Sends a produce request for one topic's messages. Rejects with a `KafkaJSProtocolError`
   * (`topic`, `partition`, `errorMessage` set) when the broker fails the whole batch; when it
   * rejected individual records (KIP-467), the error also carries
   * `recordErrors: readonly ProduceRecordError[]`. Sends that shared a batch each get an error of
   * their own, unless the broker's answer is delivered as it is (see `ProduceRecordError`).
   */
  send(record: ProducerRecord): Promise<RecordMetadata[]>
  sendBatch(batch: ProducerBatch): Promise<RecordMetadata[]>
}

export type ProducerEvents = {
  CONNECT: 'producer.connect'
  INITIALIZED: 'producer.initialized'
  DISCONNECT: 'producer.disconnect'
  REQUEST: 'producer.network.request'
  REQUEST_TIMEOUT: 'producer.network.request_timeout'
  REQUEST_QUEUE_SIZE: 'producer.network.request_queue_size'
  AUTHENTICATION_FAILURE: 'producer.network.authentication_failure'
  /** Not emitted by this release. */
  LOCK_TIMEOUT: 'producer.network.lock_timeout'
  TOPIC_RECREATED: 'producer.cluster.topic_recreated'
  REBOOTSTRAP: 'producer.cluster.rebootstrap'
}

export type Producer = Sender & ClientTelemetry & {
  connect(): Promise<void>
  /**
   * Flushes the call-time snapshot of both accumulators. Send failures remain on their own promises.
   * A call timeout rejects with KafkaJSTimeout and leaves sends running. Invalid options reject
   * before flushing; timeout is an integer from 0 through 2147483647.
   */
  flush(options?: { timeout?: number }): Promise<void>
  /**
   * Delivers accumulated sends and aborts an open transaction. With a timeout, closes at its
   * deadline: never-written work ends unsent and previously written work ends unknown. An unknown
   * commit stays pending and is never aborted. Without a timeout, request timeout enforcement
   * disabled can make close unbounded. Non-object arguments are ignored at runtime; an invalid
   * object timeout returns a rejected Promise before any lifecycle change.
   */
  disconnect(options?: { timeout?: number }): Promise<void>
  disconnect(): Promise<void>
  isIdempotent(): boolean
  readonly events: ProducerEvents
  on(
    eventName: ProducerEvents['CONNECT'],
    listener: (event: ConnectEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ProducerEvents['INITIALIZED'],
    listener: (event: InitializedEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ProducerEvents['DISCONNECT'],
    listener: (event: DisconnectEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ProducerEvents['REQUEST'],
    listener: (event: RequestEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ProducerEvents['REQUEST_QUEUE_SIZE'],
    listener: (event: RequestQueueSizeEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ProducerEvents['REQUEST_TIMEOUT'],
    listener: (event: RequestTimeoutEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ProducerEvents['AUTHENTICATION_FAILURE'],
    listener: (event: AuthenticationFailureEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ProducerEvents['LOCK_TIMEOUT'],
    listener: (event: LockTimeoutEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ProducerEvents['TOPIC_RECREATED'],
    listener: (event: TopicRecreatedEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ProducerEvents['REBOOTSTRAP'],
    listener: (event: RebootstrapEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ValueOf<ProducerEvents>,
    listener: (event: InstrumentationEvent<any>) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  transaction(): Promise<Transaction>
  logger(): Logger
}

/** What `consumer.groupMetadata()` returns: the membership a transactional offset commit carries. */
export interface ConsumerGroupMetadata {
  groupId: string
  /** Generation id under the classic protocol; member epoch under groupProtocol: 'consumer'. */
  generationId: number
  memberId: string
  groupInstanceId: string | null
}

export type TransactionOffsets = {
  topics: Array<{
    topic: string
    partitions: Array<{
      partition: number
      offset: string
      /** KIP-320 committed leader epoch; -1 when omitted. */
      leaderEpoch?: number
      metadata?: string | null
    }>
  }>
}

export type Transaction = Sender & {
  /**
   * Adds consumed offsets to the transaction: with `consumerGroupMetadata` (from
   * `consumer.groupMetadata()`) the commit is fenced against a stale member (KIP-447), with
   * `consumerGroupId` it is not. Exactly one of the two.
   */
  sendOffsets(
    offsets: TransactionOffsets &
      (
        | { consumerGroupMetadata: ConsumerGroupMetadata; consumerGroupId?: never }
        | { consumerGroupId: string; consumerGroupMetadata?: never }
      )
  ): Promise<void>
  commit(): Promise<void>
  abort(): Promise<void>
  isActive(): boolean
}

export type ConsumerGroup = {
  groupId: string
  generationId: number
  memberId: string
  coordinator: Broker
}

export type MemberDescription = {
  clientHost: string
  clientId: string
  memberId: string
  memberAssignment: Buffer
  memberMetadata: Buffer
  /** Static membership id, `null` for a dynamic member. */
  groupInstanceId?: string | null
  rackId?: string | null
  /** Consumer-protocol members only; `null` for a classic member. */
  memberEpoch?: number | null
  /** Decoded current assignment. `[]` for a classic member whose assignment could not be decoded. */
  assignment?: TopicPartitions[]
  /** Consumer-protocol members only; `null` otherwise. */
  targetAssignment?: TopicPartitions[] | null
  /** Reported by ConsumerGroupDescribe v1 only; `null` otherwise. */
  memberType?: 'classic' | 'consumer' | null
  /** Consumer-protocol members only; `[]` for a classic member. */
  subscribedTopics?: string[]
  /** `''` for a consumer-protocol member that subscribed by name; `null` for a classic member. */
  subscribedTopicRegex?: string | null
}

// See https://github.com/apache/kafka/blob/2.4.0/clients/src/main/java/org/apache/kafka/common/ConsumerGroupState.java#L25
// 'Assigning', 'Reconciling' and 'NotReady' are the newer group states of
// https://github.com/apache/kafka/blob/trunk/clients/src/main/java/org/apache/kafka/common/GroupState.java
export type ConsumerGroupState =
  | 'Unknown'
  | 'PreparingRebalance'
  | 'CompletingRebalance'
  | 'Stable'
  | 'Dead'
  | 'Empty'
  | 'Assigning'
  | 'Reconciling'
  | 'NotReady'

export type GroupDescription = {
  groupId: string
  members: MemberDescription[]
  protocol: string
  protocolType: string
  /** An empty string at run time when a consumer-protocol group's description failed. */
  state: ConsumerGroupState
  /** Group-level error for this id; `0` when the description succeeded. */
  errorCode: number
  errorMessage?: string | null
  /** `''` when a consumer-protocol group's description failed, so its type is unknown. */
  groupType?: 'classic' | 'consumer' | 'share' | 'streams' | 'unknown' | ''
  /** Consumer groups only; `null` for a classic group. */
  groupEpoch?: number | null
  assignmentEpoch?: number | null
  /** Server-side assignor name for a consumer group; `null` for a classic group. */
  assignorName?: string | null
  /** `null` when authorized operations were not requested. */
  authorizedOperations?: number | null
}

export type GroupDescriptions = {
  groups: GroupDescription[]
}

export type TopicPartitions = { topic: string; partitions: number[] }

export type TopicPartition = {
  topic: string
  partition: number
}
/**
 * An offset that `consumer.seek` and `consumer.commitOffsets` read: a decimal integer string, a
 * safe-integer `number` or a `bigint`. A `Long` is read too. Pass an offset above
 * `Number.MAX_SAFE_INTEGER` as a string or a `bigint`.
 */
export type OffsetValue = string | number | bigint

/** One entry `consumer.commitOffsets` takes. */
export type CommitOffsetEntry = TopicPartition & {
  offset: OffsetValue
  metadata?: string | null
  leaderEpoch?: number | null
}

export type TopicPartitionOffset = TopicPartition & {
  offset: string
}
export type TopicPartitionOffsetAndMetadata = TopicPartitionOffset & {
  metadata?: string | null
}

export type Batch = {
  topic: string
  partition: number
  highWatermark: string
  messages: KafkaMessage[]
  isEmpty(): boolean
  firstOffset(): string | null
  lastOffset(): string
  offsetLag(): string
  offsetLagLow(): string
}

/** Filters for `admin.listGroups`. Values are lower-case, e.g. `'stable'`, `'consumer'`. */
export type ListGroupsOptions = { states?: string[]; types?: string[] }

export type GroupOverview = {
  groupId: string
  protocolType: string
  /** Wire-cased state, e.g. `'Stable'`. `''` against a broker whose ListGroups version lacks it. */
  groupState: string
  /**
   * Lower-cased by the client. `''` against a broker whose ListGroups version lacks it.
   *
   * The literals are the group types Kafka defines today and are there for autocomplete; a type a
   * newer broker introduces is passed through lower-cased rather than dropped, so the union stays
   * open and an exhaustive `switch` over it needs a `default`.
   */
  groupType: 'classic' | 'consumer' | 'share' | 'streams' | 'unknown' | '' | (string & {})
}

export type DeleteGroupsResult = {
  groupId: string
  errorCode?: number
  error?: KafkaJSProtocolError
  /** The broker's message for the group: DeleteGroups v3 and later; `null` when it sent none. */
  errorMessage?: string | null
}

export type ShareGroupMemberDescription = {
  memberId: string
  rackId: string | null
  memberEpoch: number
  clientId: string
  clientHost: string
  subscribedTopics: string[]
  assignment: Array<{ topic: string; topicId: string; partitions: number[] }>
}

export type ShareGroupDescription = {
  groupId: string
  /** The broker's state name, e.g. `'Stable'` or `'Empty'`; `''` when it names none. */
  state: string
  groupEpoch: number
  assignmentEpoch: number
  assignorName: string
  members: ShareGroupMemberDescription[]
  /** Group-level error for this id; `0` when the description succeeded. */
  errorCode: number
  errorMessage: string | null
  /** The raw signed INT32 mask (unknown bits kept); `null` when not requested or the broker sent the absent sentinel. As `GroupDescription`. */
  authorizedOperations: number | null
}

export type ShareGroupPartitionOffset = {
  partition: number
  /** The first offset the group has not finished with, as an exact decimal string. */
  startOffset: string
  leaderEpoch: number
  /** An exact decimal string; `null` when the broker reports the lag as unknown (−1). */
  lag: string | null
  errorCode: number
  error?: KafkaJSProtocolError
}

export type ShareGroupTopicOffsets = {
  topic: string
  topicId: string
  partitions: ShareGroupPartitionOffset[]
}

export type ShareGroupAlterOffsetsResult = {
  topic: string
  topicId: string
  partitions: Array<{ partition: number; errorCode: number; error?: KafkaJSProtocolError }>
}

export type ShareGroupDeleteOffsetsResult = {
  topic: string
  topicId: string
  errorCode: number
  error?: KafkaJSProtocolError
}

export type ConsumerEvents = {
  HEARTBEAT: 'consumer.heartbeat'
  LOG_TRUNCATION: 'consumer.log_truncation'
  COMMIT_OFFSETS: 'consumer.commit_offsets'
  GROUP_JOIN: 'consumer.group_join'
  FETCH_START: 'consumer.fetch_start'
  FETCH: 'consumer.fetch'
  START_BATCH_PROCESS: 'consumer.start_batch_process'
  END_BATCH_PROCESS: 'consumer.end_batch_process'
  CONNECT: 'consumer.connect'
  DISCONNECT: 'consumer.disconnect'
  STOP: 'consumer.stop'
  CRASH: 'consumer.crash'
  REBALANCING: 'consumer.rebalancing'
  PARTITION_HALTED: 'consumer.partition_halted'
  PARTITIONS_ASSIGNED: 'consumer.partitions_assigned'
  PARTITIONS_REVOKED: 'consumer.partitions_revoked'
  PARTITIONS_LOST: 'consumer.partitions_lost'
  POSITION_CHECK_DELAYED: 'consumer.position_check_delayed'
  POLL_INTERVAL_EXCEEDED: 'consumer.poll_interval_exceeded'
  HANDLER_WAIT_EXCEEDED: 'consumer.handler_wait_exceeded'
  RECEIVED_UNSUBSCRIBED_TOPICS: 'consumer.received_unsubscribed_topics'
  TOPIC_METADATA_STATUS: 'consumer.topic_metadata_status'
  REQUEST: 'consumer.network.request'
  REQUEST_TIMEOUT: 'consumer.network.request_timeout'
  REQUEST_QUEUE_SIZE: 'consumer.network.request_queue_size'
  AUTHENTICATION_FAILURE: 'consumer.network.authentication_failure'
  TOPIC_RECREATED: 'consumer.cluster.topic_recreated'
  REBOOTSTRAP: 'consumer.cluster.rebootstrap'
}
export type LogTruncationEvent = InstrumentationEvent<{
  topic: string
  partition: number
  offset: string
  divergingOffset: string | null
  leaderEpoch: number
}>
export type ConsumerHeartbeatEvent = InstrumentationEvent<{
  groupId: string
  memberId: string
  groupGenerationId: number
  groupInstanceId: string | null
}>
export type ConsumerCommitOffsetsEvent = InstrumentationEvent<{
  groupId: string
  memberId: string
  groupGenerationId: number
  groupInstanceId: string | null
  topics: Array<{
    topic: string
    partitions: Array<{
      /**
       * A string for an automatic commit and for `commitOffsetsIfNecessary()` without offsets, as in
       * kafkajs 2.2.4. Explicit commits report a number. Convert either with `Number(partition)`.
       */
      partition: number | string
      /**
       * A string for an automatic commit and for `commitOffsetsIfNecessary()` without offsets. For
       * `consumer.commitOffsets(offsets)` it is an object at run time, as in kafkajs 2.2.4, and for
       * `commitOffsetsIfNecessary(offsets)` the string, number or bigint you passed. Read it with
       * `String(offset)`, which works for all of them.
       */
      offset: string
      leaderEpoch?: number
      metadata?: string | null
    }>
  }>
}>
export interface IMemberAssignment {
  [key: string]: number[]
}
export type ConsumerGroupJoinEvent = InstrumentationEvent<{
  duration: number
  groupId: string
  isLeader: boolean
  /** `null` under `groupProtocol: 'consumer'`, where the group has no leader. */
  leaderId: string | null
  /** The selected assigner protocol name; the server assignor name, or `''`, under 'consumer'. */
  groupProtocol: string
  /** Which membership protocol this member joined with. */
  membershipProtocol: 'classic' | 'consumer'
  memberId: string
  memberAssignment: IMemberAssignment
  rebalanceProtocol: 'eager' | 'cooperative'
}>
export type ConsumerFetchStartEvent = InstrumentationEvent<{ nodeId: number }>
export type ConsumerFetchEvent = InstrumentationEvent<{
  /** Always 0; kept for compatibility. */
  numberOfBatches: number
  duration: number
  nodeId: number
}>
interface IBatchProcessEvent {
  topic: string
  partition: number
  highWatermark: string
  offsetLag: string
  offsetLagLow: string
  batchSize: number
  /** `null` for a batch with no record at or after the fetch offset, as after compaction. */
  firstOffset: string | null
  lastOffset: string
}
export type ConsumerStartBatchProcessEvent = InstrumentationEvent<IBatchProcessEvent>
export type ConsumerEndBatchProcessEvent = InstrumentationEvent<
  IBatchProcessEvent & { duration: number }
>
export type ConsumerCrashEvent = InstrumentationEvent<{
  error: Error
  groupId: string | null
  restart: boolean
}>
export type ConsumerRebalancingEvent = InstrumentationEvent<{
  groupId: string
  /** `null` when the coordinator rejected this member's id, which is dropped before the rejoin. */
  memberId: string | null
  /** Which membership protocol this round belongs to. */
  membershipProtocol: 'classic' | 'consumer'
  /**
   * Why the rebalance started. Absent when no reason was recorded. The text passed to
   * `enforceRebalance` is reported as given, so any string can occur.
   */
  reason?:
    | 'rebalance-in-progress'
    | 'lost'
    | 'poll-interval-exceeded'
    | 'partitions-revoked'
    | 'stale-assignment'
    | 'coordinator-changed'
    | 'assignment-changed'
    | 'fenced'
    | 'subscription-changed'
    | 'enforced-rebalance'
    | (string & {})
}>
/** Payload of `PARTITIONS_ASSIGNED`, `PARTITIONS_REVOKED` and `PARTITIONS_LOST`. */
export type ConsumerPartitionsEvent = InstrumentationEvent<{
  groupId: string
  /** `null` while this member has no id: before its first successful join, or after one was lost. */
  memberId: string | null
  /** `null` once the generation has been dropped, which is the case on `PARTITIONS_LOST`. */
  generationId: number | null
  partitions: Array<{ topic: string; partitions: number[] }>
}>
export type ConsumerPartitionsAssignedEvent = ConsumerPartitionsEvent
export type ConsumerPartitionsRevokedEvent = ConsumerPartitionsEvent
export type ConsumerPartitionsLostEvent = ConsumerPartitionsEvent
export interface ConsumerPartitionHaltedBase {
  groupId: string | null
  /** `null` while this member has no id, as on the partition events. */
  memberId: string | null
  topic: string
  partition: number
}
/**
 * One partition halted. A structurally corrupt Fetch batch halts it and a seek past the batch
 * resumes it; under `offsetReset: 'none'` a missing, out-of-range or truncated position halts it
 * until an explicit seek, a revoke, a recreation or a restart.
 */
export type ConsumerPartitionHaltedEventPayload = ConsumerPartitionHaltedBase &
  (
    | {
        reason: KafkaJSCorruptRecordError['reason']
        /** The first offset of the unreadable batch, as a decimal string. */
        offset: string
        error: KafkaJSCorruptRecordError
        /** Where `consumer.seek` goes to skip the batch; only for a validated batch boundary. */
        nextOffset?: string
        /** The codec of a compressed batch, when present on the error. */
        codec?: 'gzip' | 'snappy' | 'lz4' | 'zstd'
        /** The bound in force: bytes; for a `count`, records over the record ceiling or headers over the header ceiling. */
        limit?: number
      }
    | { reason: 'no-offset'; offset: null; error: KafkaJSNoOffsetError }
    | {
        reason: 'offset-out-of-range'
        /** The offset the Fetch asked for, as a decimal string, when it is known. */
        offset: string | null
        error: KafkaJSNoOffsetError
      }
  )
export type ConsumerPartitionHaltedEvent = InstrumentationEvent<ConsumerPartitionHaltedEventPayload>
/**
 * Partitions are not fetched because their leader has not confirmed the consumer's position yet.
 * Sent after five seconds of waiting and then once a minute while they wait.
 */
export type ConsumerPositionCheckDelayedEvent = InstrumentationEvent<{
  groupId: string | null
  memberId: string | null
  /** The leader that was asked. */
  nodeId: number
  partitions: Array<{ topic: string; partitions: number[] }>
  waitedMs: number
  /** Why the last attempt failed; `null` while the leader has not answered at all. */
  error: Error | null
}>
export type ConsumerPollIntervalExceededEvent = InstrumentationEvent<{
  groupId: string
  /** `null` while this member has no id: before its first successful join, or after one was lost. */
  memberId: string | null
  /** `null` once the generation has been dropped. */
  generationId: number | null
  maxPollInterval: number
  elapsedMs: number
  isStatic: boolean
}>
export type ConsumerHandlerWaitExceededEvent = InstrumentationEvent<{
  /** `undefined` in a consumer without a group. */
  groupId: string | undefined
  /** `null` while this member has no id. */
  memberId: string | null
  /** Handlers still inside `eachMessage`/`eachBatch` when the wait passed `maxPollInterval`. */
  inFlightHandlers: number
  maxPollInterval: number
  waitedMs: number
}>
export type ConsumerReceivedUnsubcribedTopicsEvent = InstrumentationEvent<{
  groupId: string
  generationId: number
  memberId: string
  assignedTopics: string[]
  topicsSubscribed: string[]
  topicsNotSubscribed: string[]
}>
/**
 * A subscribed topic's metadata changed between unavailable (a refresh answered
 * UNKNOWN_TOPIC_OR_PARTITION; the other topics keep consuming and the topic stays subscribed) and
 * available again. Emitted on change only. `available` means the metadata is back, not that
 * records or an assignment arrived.
 */
export type ConsumerTopicMetadataStatusEvent = InstrumentationEvent<
  | {
      groupId: string | null
      topic: string
      status: 'unavailable'
      type: 'UNKNOWN_TOPIC_OR_PARTITION'
      code: 3
    }
  | { groupId: string | null; topic: string; status: 'available'; type: null; code: 0 }
>

export interface OffsetsByTopicPartition {
  topics: Array<{
    topic: string
    /** `uncommittedOffsets()` gives `partition` as a string at run time, as in kafkajs 2.2.4. */
    partitions: Array<PartitionOffset & { leaderEpoch?: number }>
  }>
}

/** The offsets `commitOffsetsIfNecessary` of `eachBatch` commits; each offset is an `OffsetValue`. */
export interface CommitOffsetsPayload {
  topics: Array<{
    topic: string
    partitions: Array<{ partition: number; offset: OffsetValue; leaderEpoch?: number | null }>
  }>
}

export interface EachMessagePayload {
  topic: string
  partition: number
  message: KafkaMessage
  heartbeat(): Promise<void>
  pause(): () => void
}

export interface EachBatchPayload {
  batch: Batch
  resolveOffset(offset: OffsetValue): void
  heartbeat(): Promise<void>
  pause(): () => void
  commitOffsetsIfNecessary(offsets?: CommitOffsetsPayload): Promise<void>
  uncommittedOffsets(): OffsetsByTopicPartition
  isRunning(): boolean
  isStale(): boolean
}

/**
 * Type alias to keep compatibility with @types/kafkajs
 * @see https://github.com/DefinitelyTyped/DefinitelyTyped/blob/712ad9d59ccca6a3cc92f347fea0d1c7b02f5eeb/types/kafkajs/index.d.ts#L321-L325
 */
export type ConsumerEachMessagePayload = EachMessagePayload

/**
 * Type alias to keep compatibility with @types/kafkajs
 * @see https://github.com/DefinitelyTyped/DefinitelyTyped/blob/712ad9d59ccca6a3cc92f347fea0d1c7b02f5eeb/types/kafkajs/index.d.ts#L327-L336
 */
export type ConsumerEachBatchPayload = EachBatchPayload

export type EachBatchHandler = (payload: EachBatchPayload) => Promise<void>
export type EachMessageHandler = (payload: EachMessagePayload) => Promise<void>

/** What an awaited rebalance callback receives; the event payload at the stage it runs at. */
export interface ConsumerRebalancePayload {
  groupId: string
  /** `null` before the first join of a classic member. */
  memberId: string | null
  generationId: number | null
  partitions: TopicPartitions[]
}
/** Awaited run-scoped callbacks; an absent `onPartitionsLost` falls back to `onPartitionsRevoked`. */
export interface ConsumerRebalanceListener {
  onPartitionsRevoked?(payload: ConsumerRebalancePayload): void | Promise<void>
  onPartitionsAssigned?(payload: ConsumerRebalancePayload): void | Promise<void>
  onPartitionsLost?(payload: ConsumerRebalancePayload): void | Promise<void>
}

export type ConsumerRunConfig = {
  /** Awaited rebalance callbacks owned by this run. */
  rebalanceListener?: ConsumerRebalanceListener
  autoCommit?: boolean
  autoCommitInterval?: number | null
  autoCommitThreshold?: number | null
  eachBatchAutoResolve?: boolean
  partitionsConsumedConcurrently?: number
  eachBatch?: EachBatchHandler
  eachMessage?: EachMessageHandler
}

/** Starting policy when no usable committed offset exists. TypeScript 4.1 or later. */
export type ConsumerOffsetReset = 'earliest' | 'latest' | 'none' | `by_duration:${string}`

/**
 * @deprecated Replaced by ConsumerSubscribeTopics
 */
export type ConsumerSubscribeTopic = {
  topic: string | RegExp
  topics?: never
  regex?: never
  fromBeginning?: boolean
  offsetReset?: ConsumerOffsetReset
}
export type ConsumerSubscribeTopics = {
  topics: (string | RegExp)[]
  topic?: never
  regex?: never
  fromBeginning?: boolean
  offsetReset?: ConsumerOffsetReset
}
/**
 * A broker-evaluated regular expression subscription, available only under
 * `groupProtocol: 'consumer'`. The pattern is sent verbatim as an RE2 expression and is evaluated
 * by the coordinator, so topics created later are picked up without a client-side metadata poll.
 * It cannot be combined with a topic or `topics` subscription on the same consumer - the runtime
 * throws, and the `never`-branded keys above make the same mistake a compile error.
 */
export type ConsumerSubscribeRegex = {
  regex: string
  topic?: never
  topics?: never
  fromBeginning?: boolean
  offsetReset?: ConsumerOffsetReset
}

export type Consumer = ClientTelemetry & {
  connect(): Promise<void>
  /**
   * `leaveGroup: true` makes the member leave the group, so its partitions are handed over at
   * once, even a static member, which otherwise stays until its `sessionTimeout`; `false` skips
   * the leave a dynamic member sends by default, and the group notices when the session or the
   * heartbeat expires. An omitted `leaveGroup` keeps the default. An argument that is not an
   * options object is ignored at run time, as in 2.2.4; the signature rejects it, but passing
   * `consumer.disconnect` itself to a signal handler still compiles. The signature without
   * parameters comes last so that `Parameters<Consumer['disconnect']>` is `[]`, as in 2.2.4.
   *
   * Bounds this close in milliseconds when timeout is set (integer 0..2147483647).
   * Zero starts no final commit or leave; omitted preserves natural waiting.
   * Concurrent closes retain the first close's timeout and leave choice.
   * A transmitted commit can still apply after the local deadline.
   * @throws KafkaJSInvalidConfigurationError for an invalid timeout
   * Inside a handler, resolves on acceptance. Return from the handler to let cleanup finish.
   * @throws KafkaJSNonRetriableError for an invalid leaveGroup value
   */
  disconnect(options?: { leaveGroup?: boolean; timeout?: number }): Promise<void>
  disconnect(): Promise<void>
  subscribe(
    subscription: ConsumerSubscribeTopics | ConsumerSubscribeTopic | ConsumerSubscribeRegex
  ): Promise<void>
  /**
   * Stops fetching, waits for running handlers, commits what auto-commit still owes and leaves the
   * group (a static member keeps its place). Inside a handler, resolves on acceptance.
   */
  stop(): Promise<void>
  run(config?: ConsumerRunConfig): Promise<void>
  /**
   * Requests one classic rejoin (KIP-568) and resolves when it is accepted, not when the round ends.
   * Rejects with the consumer protocol and with a consumer that is not running.
   */
  enforceRebalance(reason?: string): Promise<void>
  /**
   * The consumer's group membership, for `transaction.sendOffsets({ consumerGroupMetadata })`.
   * A snapshot taken at the call: read it again after every rebalance.
   * @throws KafkaJSNonRetriableError before run() and after stop()
   */
  groupMetadata(): ConsumerGroupMetadata
  /**
   * Commits offsets. Each `offset` is read like the one of `seek` but must not be negative: any
   * other value, a negative one, or one above 9223372036854775807 throws
   * `KafkaJSNonRetriableError` before any request is sent, and one invalid offset refuses the
   * whole call.
   */
  commitOffsets(topicPartitions: Array<CommitOffsetEntry>): Promise<void>
  /**
   * Moves the position of one partition. `offset` is a decimal integer string, a safe-integer
   * `number`, a `bigint` or a `Long` (an object whose `value` is a `bigint`), from 0 to
   * 9223372036854775807, or `-1` (latest) or `-2` (earliest). Anything else (`NaN`, a fraction, a
   * number above `Number.MAX_SAFE_INTEGER`, `'1e3'`, `' 12'`, `'0x10'`, a boolean, an array, `null`)
   * throws `KafkaJSNonRetriableError`: `Invalid offset, expected a long received …`.
   * @throws KafkaJSNonRetriableError for an invalid topic, partition or offset
   */
  seek(topicPartitionOffset: TopicPartition & { offset: OffsetValue }): void
  describeGroup(): Promise<GroupDescription>
  pause(topics: Array<{ topic: string; partitions?: number[] }>): void
  paused(): TopicPartitions[]
  resume(topics: Array<{ topic: string; partitions?: number[] }>): void
  /**
   * Validates and replaces a manual assignment before run; exclusive with subscribe until unsubscribe.
   * @param topicPartitions nonempty topic rows with unique valid partition IDs
   * @param options reset policy for the replacement
   * @returns completion after metadata validation and atomic selection
   * @throws KafkaJSNonRetriableError for invalid input, unavailable partitions or incompatible mode
   */
  assign(topicPartitions: TopicPartitions[], options?: ConsumerAssignOptions): Promise<void>
  /**
   * Stops first, then clears subscription/manual intent while keeping the connection.
   * @returns acceptance inside a handler, otherwise completion after stop and retirement
   */
  unsubscribe(): Promise<void>
  /** @returns sorted defensive acquired assignment; empty before join or after stop */
  assignment(): TopicPartitions[]
  /** @returns sorted defensive subscribed names; empty for manual consumers */
  subscription(): string[]
  /**
   * Resolves pending seek/reset work and reads the latest position within the same acquisition.
   * @param topicPartition currently acquired topic and partition
   * @returns nonnegative decimal next position, including sparse/control offsets
   * @throws Error for invalid input, acquisition retirement or reset refusal
   */
  position(topicPartition: TopicPartition): Promise<string>
  /**
   * Reads stable broker offsets without changing local position or borrowing membership identity.
   * @param topicPartitions unique valid pairs, assigned or unassigned; empty needs no request
   * @returns rows in input order with nullable offsets and commit metadata
   * @throws Error without a group or for invalid input, broker failure or foreign-group response
   */
  committed(topicPartitions: TopicPartition[]): Promise<ConsumerCommittedOffset[]>
  on(
    eventName: ConsumerEvents['HEARTBEAT'],
    listener: (event: ConsumerHeartbeatEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ConsumerEvents['LOG_TRUNCATION'],
    listener: (event: LogTruncationEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ConsumerEvents['COMMIT_OFFSETS'],
    listener: (event: ConsumerCommitOffsetsEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ConsumerEvents['GROUP_JOIN'],
    listener: (event: ConsumerGroupJoinEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ConsumerEvents['FETCH_START'],
    listener: (event: ConsumerFetchStartEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ConsumerEvents['FETCH'],
    listener: (event: ConsumerFetchEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ConsumerEvents['START_BATCH_PROCESS'],
    listener: (event: ConsumerStartBatchProcessEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ConsumerEvents['END_BATCH_PROCESS'],
    listener: (event: ConsumerEndBatchProcessEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ConsumerEvents['CONNECT'],
    listener: (event: ConnectEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ConsumerEvents['DISCONNECT'],
    listener: (event: DisconnectEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ConsumerEvents['STOP'],
    listener: (event: InstrumentationEvent<undefined>) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ConsumerEvents['CRASH'],
    listener: (event: ConsumerCrashEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ConsumerEvents['REBALANCING'],
    listener: (event: ConsumerRebalancingEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ConsumerEvents['PARTITIONS_ASSIGNED'],
    listener: (event: ConsumerPartitionsAssignedEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ConsumerEvents['PARTITIONS_REVOKED'],
    listener: (event: ConsumerPartitionsRevokedEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ConsumerEvents['PARTITIONS_LOST'],
    listener: (event: ConsumerPartitionsLostEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ConsumerEvents['PARTITION_HALTED'],
    listener: (event: ConsumerPartitionHaltedEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ConsumerEvents['POSITION_CHECK_DELAYED'],
    listener: (event: ConsumerPositionCheckDelayedEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ConsumerEvents['POLL_INTERVAL_EXCEEDED'],
    listener: (event: ConsumerPollIntervalExceededEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ConsumerEvents['HANDLER_WAIT_EXCEEDED'],
    listener: (event: ConsumerHandlerWaitExceededEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ConsumerEvents['RECEIVED_UNSUBSCRIBED_TOPICS'],
    listener: (event: ConsumerReceivedUnsubcribedTopicsEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ConsumerEvents['TOPIC_METADATA_STATUS'],
    listener: (event: ConsumerTopicMetadataStatusEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ConsumerEvents['REQUEST'],
    listener: (event: RequestEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ConsumerEvents['REQUEST_TIMEOUT'],
    listener: (event: RequestTimeoutEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ConsumerEvents['REQUEST_QUEUE_SIZE'],
    listener: (event: RequestQueueSizeEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ConsumerEvents['AUTHENTICATION_FAILURE'],
    listener: (event: AuthenticationFailureEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ConsumerEvents['TOPIC_RECREATED'],
    listener: (event: TopicRecreatedEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ConsumerEvents['REBOOTSTRAP'],
    listener: (event: RebootstrapEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ValueOf<ConsumerEvents>,
    listener: (event: InstrumentationEvent<any>) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  logger(): Logger
  readonly events: ConsumerEvents
}

/** `implicit`: a handler that returns accepts what it did not acknowledge. `explicit`: it must acknowledge every message. */
export type ShareAcknowledgementMode = 'implicit' | 'explicit'

/** How many records the broker may acquire for one fetch: at most `maxRecords`, or whole batches (which may exceed it). */
export type ShareAcquireMode = 'batch_optimized' | 'record_limit'

/** `accept`: done. `release`: deliver again, to anyone. `reject`: never deliver again. */
export type ShareAcknowledgeType = 'accept' | 'release' | 'reject'

export interface ShareConsumerConfig extends ClientTelemetryConfig {
  groupId: string
  /** Default `'implicit'`. */
  acknowledgementMode?: ShareAcknowledgementMode
  /** Default `'record_limit'`: a record the broker acquired and nobody started still spends one of its delivery attempts. */
  acquireMode?: ShareAcquireMode
  /** Most records one fetch may acquire, an integer from 1 to 2147483647. Default 500. */
  maxRecords?: number
  /** Per-batch decompression limit and per-node decode budget in bytes, an integer from 1 to 2147483647. Default 67108864. */
  maxDecompressedBatchBytes?: number
  /** Default 1. */
  minBytes?: number
  /** A response target, not a memory ceiling. Default 10485760. */
  maxBytes?: number
  /** How long a fetch waits for records, from 0 to 2147483647 ms. Default 500. */
  maxWaitTimeInMs?: number
  metadataMaxAge?: number
  /** The longest a handler may run before the member leaves the group, in ms. Default 300000. */
  maxPollInterval?: number
  rackId?: string
  retry?: RetryOptions & { restartOnFailure?: (err: Error) => Promise<boolean> }
  allowAutoTopicCreation?: boolean
  maxInFlightRequests?: number | null
  /** Default `true`. On checksum failure, preserve the valid prefix, release the undecoded acquired remainder and report the error. */
  checkCrcs?: boolean
  /** Not accepted: a share group has no client-side offsets, assigners, sessions or isolation. */
  fromBeginning?: never
  readUncommitted?: never
  groupInstanceId?: never
  partitionAssigners?: never
  sessionTimeout?: never
  rebalanceTimeout?: never
  heartbeatInterval?: never
  groupProtocol?: never
  groupRemoteAssignor?: never
  maxBytesPerPartition?: never
  maxPrefetchBatches?: never
}

/**
 * A delivered record: the usual record fields plus how many times the broker has handed it out.
 * Its `key`, `value` and header `Buffer`s are zero-copy views of the fetched records; copy them
 * with `Buffer.from(...)` to keep them past the handler.
 */
export interface ShareMessage {
  key: Buffer | null
  value: Buffer | null
  timestamp: string
  attributes: number
  offset: string
  headers: IHeaders
  /** 1 on the first delivery; a release or an expired lock makes the next one 2, and so on. */
  deliveryCount: number
}

export interface ShareBatch {
  topic: string
  partition: number
  messages: ShareMessage[]
  /** How long the broker holds these records for this member after the fetch, in ms. */
  acquisitionLockTimeoutMs: number
}

export interface EachShareMessagePayload {
  topic: string
  partition: number
  message: ShareMessage
  /** The last call before the handler returns decides; a call after it returned throws. Without a type: `'accept'`.
   * A forced close sends the decision already made, so call it only after the work is finished. */
  acknowledge(type?: ShareAcknowledgeType): void
  /** Extends the lock; resolves with the lock duration the broker applied, in ms. Needs Kafka 4.2+. */
  renew(): Promise<number>
  isRunning(): boolean
}

export interface EachShareBatchPayload {
  batch: ShareBatch
  /** The last call per message before the handler returns decides; a message of another batch throws.
   * A forced close sends the decision already made, so call it only after the work is finished. */
  acknowledge(message: ShareMessage | { offset: string }, type?: ShareAcknowledgeType): void
  renew(messages?: Array<ShareMessage | { offset: string }>): Promise<number>
  isRunning(): boolean
}

export type EachShareMessageHandler = (payload: EachShareMessagePayload) => Promise<void>
export type EachShareBatchHandler = (payload: EachShareBatchPayload) => Promise<void>

/** Exactly one of the two handlers. */
export type ShareConsumerRunConfig = XOR<{ eachMessage: EachShareMessageHandler }, { eachBatch: EachShareBatchHandler }>

export type ShareSubscribeTopics = {
  topics: string[]
  topic?: never
  regex?: never
  fromBeginning?: never
  offsetReset?: never
}

export type ShareConsumerEvents = {
  HEARTBEAT: 'share_consumer.heartbeat'
  GROUP_JOIN: 'share_consumer.group_join'
  ASSIGNMENT_CHANGED: 'share_consumer.assignment_changed'
  FETCH: 'share_consumer.fetch'
  ACKNOWLEDGE: 'share_consumer.acknowledge'
  SESSION_RESET: 'share_consumer.session_reset'
  LOCK_EXPIRED: 'share_consumer.lock_expired'
  HANDLER_ERROR: 'share_consumer.handler_error'
  CONNECT: 'share_consumer.connect'
  DISCONNECT: 'share_consumer.disconnect'
  STOP: 'share_consumer.stop'
  CRASH: 'share_consumer.crash'
  REQUEST: 'share_consumer.network.request'
  REQUEST_TIMEOUT: 'share_consumer.network.request_timeout'
  REQUEST_QUEUE_SIZE: 'share_consumer.network.request_queue_size'
  AUTHENTICATION_FAILURE: 'share_consumer.network.authentication_failure'
  TOPIC_RECREATED: 'share_consumer.cluster.topic_recreated'
  REBOOTSTRAP: 'share_consumer.cluster.rebootstrap'
}

export type ShareConsumerHeartbeatEvent = InstrumentationEvent<{
  groupId: string
  memberId: string
  memberEpoch: number
  heartbeatIntervalMs: number
}>
export type ShareConsumerGroupJoinEvent = InstrumentationEvent<{
  groupId: string
  memberId: string
  memberEpoch: number
}>
export type ShareConsumerAssignmentChangedEvent = InstrumentationEvent<{
  groupId: string
  memberId: string
  memberEpoch: number
  assignment: TopicPartitions[]
  added: TopicPartitions[]
  removed: TopicPartitions[]
}>
export type ShareConsumerFetchEvent = InstrumentationEvent<{
  nodeId: number
  sessionEpoch: number
  /** Acquired records handed to handlers, gaps and corrupt batches excluded. */
  numberOfRecords: number
  numberOfGaps: number
  acknowledgementsPiggybacked: number
  duration: number
}>
export type ShareConsumerAcknowledgeEvent = InstrumentationEvent<{
  topic: string
  partition: number
  /** Inclusive exact INT64 range. Terminal offsets settle once; renew results are nonterminal. */
  firstOffset: string
  lastOffset: string
  type: ShareAcknowledgeType | 'renew' | 'gap'
  /** `null` when the broker accepted it; otherwise failure or loss of confirmation, with remote outcome possibly unknown. */
  error: KafkaJSShareAcknowledgementError | null
}>
export type ShareConsumerSessionResetEvent = InstrumentationEvent<{
  nodeId: number
  reason: 'session-not-found' | 'invalid-epoch' | 'session-limit' | 'connection' | 'leader-moved' | 'membership'
  recordsDropped: number
}>
export type ShareConsumerLockExpiredEvent = InstrumentationEvent<{
  topic: string
  partition: number
  offsets: string[]
  stage: 'before-handler' | 'after-handler'
}>
export type ShareConsumerHandlerErrorEvent = InstrumentationEvent<{
  topic: string
  partition: number
  offsets: string[]
  error: Error
}>
export type ShareConsumerCrashEvent = InstrumentationEvent<{
  error: Error
  groupId: string
  restart: boolean
}>

export type ShareConsumer = ClientTelemetry & {
  /** Rejects with `KafkaJSShareGroupsNotSupportedError` when the cluster cannot run share groups. */
  connect(): Promise<void>
  /**
   * `timeout` bounds the whole shutdown, in ms (an integer from 0 to 2147483647); an argument
   * that is not an options object is ignored, so `process.on('SIGTERM', consumer.disconnect)`
   * compiles. The signature without parameters comes last so `Parameters<ShareConsumer['disconnect']>` is `[]`.
   * Inside a handler, resolves on acceptance. Return from the handler to let cleanup finish.
   */
  disconnect(options?: { timeout?: number }): Promise<void>
  disconnect(): Promise<void>
  /** Replaces the subscription; only before `run()`. */
  subscribe(subscription: ShareSubscribeTopics): Promise<void>
  subscription(): string[]
  /** What the broker has assigned this member now; `[]` before the first join and after `stop()`. */
  assignment(): TopicPartitions[]
  run(config: ShareConsumerRunConfig): Promise<void>
  /** Waits for running handlers. Inside a handler, resolves on acceptance. */
  stop(): Promise<void>
  /** Latest broker lock duration from a fetch or a successful renew, in ms; `null` until one arrives. */
  acquisitionLockTimeoutMs(): number | null
  on(
    eventName: ShareConsumerEvents['HEARTBEAT'],
    listener: (event: ShareConsumerHeartbeatEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ShareConsumerEvents['GROUP_JOIN'],
    listener: (event: ShareConsumerGroupJoinEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ShareConsumerEvents['ASSIGNMENT_CHANGED'],
    listener: (event: ShareConsumerAssignmentChangedEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ShareConsumerEvents['FETCH'],
    listener: (event: ShareConsumerFetchEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ShareConsumerEvents['ACKNOWLEDGE'],
    listener: (event: ShareConsumerAcknowledgeEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ShareConsumerEvents['SESSION_RESET'],
    listener: (event: ShareConsumerSessionResetEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ShareConsumerEvents['LOCK_EXPIRED'],
    listener: (event: ShareConsumerLockExpiredEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ShareConsumerEvents['HANDLER_ERROR'],
    listener: (event: ShareConsumerHandlerErrorEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ShareConsumerEvents['CONNECT'],
    listener: (event: ConnectEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ShareConsumerEvents['DISCONNECT'],
    listener: (event: DisconnectEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ShareConsumerEvents['STOP'],
    listener: (event: InstrumentationEvent<undefined>) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ShareConsumerEvents['CRASH'],
    listener: (event: ShareConsumerCrashEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ShareConsumerEvents['REQUEST'],
    listener: (event: RequestEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ShareConsumerEvents['REQUEST_TIMEOUT'],
    listener: (event: RequestTimeoutEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ShareConsumerEvents['REQUEST_QUEUE_SIZE'],
    listener: (event: RequestQueueSizeEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ShareConsumerEvents['AUTHENTICATION_FAILURE'],
    listener: (event: AuthenticationFailureEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ShareConsumerEvents['TOPIC_RECREATED'],
    listener: (event: TopicRecreatedEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ShareConsumerEvents['REBOOTSTRAP'],
    listener: (event: RebootstrapEvent) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  on(
    eventName: ValueOf<ShareConsumerEvents>,
    listener: (event: InstrumentationEvent<any>) => void
  ): RemoveInstrumentationEventListener<typeof eventName>
  logger(): Logger
  readonly events: ShareConsumerEvents
}

export enum CompressionTypes {
  None = 0,
  GZIP = 1,
  Snappy = 2,
  LZ4 = 3,
  ZSTD = 4,
}

export var CompressionCodecs: {
  [CompressionTypes.GZIP]: () => any
  [CompressionTypes.Snappy]: () => any
  [CompressionTypes.LZ4]: () => any
  [CompressionTypes.ZSTD]: () => any
}

/** What the caller should do about an error (KIP-1050). */
export type KafkaJSErrorCategory =
  | 'retriable'
  | 'refreshRetriable'
  | 'abortable'
  | 'applicationRecoverable'
  | 'invalidConfiguration'

export class KafkaJSError extends Error {
  readonly message: Error['message']
  readonly name: string
  readonly retriable: boolean
  /** KIP-1050 category. Present on every error this package raises through its error classes. */
  readonly category: KafkaJSErrorCategory
  readonly helpUrl?: string
  readonly cause?: Error
  /** Protocol error type, carried through when the wrapped error had one */
  readonly type?: string
  /** A Kafka error code, or the code of a Node.js error it wraps, such as `'ECONNREFUSED'` */
  readonly code?: number | string

  constructor(e: Error | string, metadata?: KafkaJSErrorMetadata)
}

export class KafkaJSNonRetriableError extends KafkaJSError {
  constructor(e: Error | string, options?: { cause?: Error })
}

/** A partition with the none policy needs an explicit starting position. */
export class KafkaJSNoOffsetError extends KafkaJSNonRetriableError {
  readonly topic: string
  readonly partition: number
  readonly reason: 'no-offset' | 'offset-out-of-range'
  /** On a log truncation only: the fetch position the leader no longer holds */
  readonly offset?: string
  /** On a log truncation only: the first offset known to diverge, `null` when unknown */
  readonly divergingOffset?: string | null
  constructor(
    e: Error | string,
    options: {
      topic: string
      partition: number
      reason: KafkaJSNoOffsetError['reason']
      offset?: string
      divergingOffset?: string | null
    }
  )
}

/** What a protocol error is built from: a row of the protocol error table, or a caught protocol error. */
export type KafkaJSProtocolErrorSource = {
  type: string
  code: number
  message: string
  retriable?: boolean
  helpUrl?: string
  category?: KafkaJSErrorCategory
}

export class KafkaJSProtocolError extends KafkaJSError {
  readonly code: number
  readonly type: string
  /** Set when the error came from a per-partition response (e.g. a failed produce batch) */
  readonly topic?: string
  /** Set when the error came from a per-partition response (e.g. a failed produce batch) */
  readonly partition?: number
  /** The broker's own message for this error, when it sent one */
  readonly errorMessage?: string | null
  /**
   * The broker's top-level message, on what `electLeaders`, `updateFeatures`,
   * `unregisterController`, `listConfigResources` and `describeCluster` with an option throw;
   * `null` when the broker sent none
   */
  readonly brokerErrorMessage?: string | null
  /** The records the broker rejected individually out of a failed produce batch (KIP-467) */
  readonly recordErrors?: readonly ProduceRecordError[]
  /**
   * Set on what `admin.deleteTopics` and `admin.createPartitions` throw: every topic the broker
   * failed, where the error itself names the first one's code.
   */
  readonly topicErrors?: Array<{
    topic: string
    errorCode: number
    errorMessage?: string | null
    topicId?: string | null
  }>
  constructor(e: KafkaJSProtocolErrorSource, options?: { retriable?: boolean })
}

/**
 * A single record the broker rejected out of a failed Produce batch (KIP-467).
 * For an eligible matched answer, each send gets a fresh native protocol error with the original
 * public fields and category. An eligible idempotent delivery timeout has a fresh protocol
 * cause for that send. Stacks are lazily formatted diagnostic text with unspecified frames.
 * The protocol error's own array is created on first read in broker order. Only entries the
 * send owns carry detached record bytes. Other entries are frozen and shared. Ineligible
 * failures keep their original error or existing retry or delivery-timeout wrapper, with raw
 * entries. See the migration guide for eligibility and failure handling.
 */
export type ProduceRecordError = {
  /** Position of the record inside the rejected batch, not an index into your `messages`. */
  readonly batchIndex: number
  /**
   * A copy of the record as the producer wrote it, in a store of its own: `key`, `value` and the
   * header values as `Buffer`s (strings UTF-8 encoded). A truthy supported snapshot timestamp is
   * reported as a decimal string. Dates and objects with a bigint `value` are normalized to
   * strings in the snapshot, including `'0'`. Numeric zero, `0n`, `null`, omission and other
   * timestamp objects omit `timestamp`. An empty string is refused when the record is sent.
   */
  readonly record?: {
    readonly key: Buffer | null
    readonly value: Buffer | null
    readonly headers: { readonly [key: string]: Buffer | readonly Buffer[] }
    readonly timestamp?: string
  }
  readonly errorMessage: string | null
}

export class KafkaJSAggregateError extends Error {
  readonly errors: (Error | string)[]
  readonly category: KafkaJSErrorCategory
  /** True when there is at least one child and every child is retriable. */
  readonly retriable: boolean
  constructor(message: Error | string, errors: (Error | string)[])
}

/** Kept for compatibility; no longer thrown. Its `name` is `'Error'`. */
export class KafkaJSFetcherRebalanceError extends Error {
  readonly category: KafkaJSErrorCategory
}

/** Retriable once the client refreshed its metadata or coordinator. */
export class KafkaJSRefreshRetriableError extends KafkaJSError {
  constructor(e: Error | string, options?: { cause?: Error })
}

/** The transaction cannot complete: abort it and keep the producer. */
export class KafkaJSTransactionAbortableError extends KafkaJSNonRetriableError {
  constructor(e: Error | string, options?: { cause?: Error })
}

/** The producer cannot continue: create a new one. */
export class KafkaJSApplicationRecoverableError extends KafkaJSNonRetriableError {
  constructor(e: Error | string, options?: { cause?: Error })
}

/** No bootstrap hostname resolved within `bootstrapResolveTimeout`: the client keeps failing; create a new one. */
export class KafkaJSBootstrapResolutionError extends KafkaJSNonRetriableError {
  constructor(e: Error | string, options?: { cause?: Error })
}

/** The configuration, a record or an ACL is wrong: fix it. */
export class KafkaJSInvalidConfigurationError extends KafkaJSNonRetriableError {
  constructor(e: Error | string, options?: { cause?: Error })
}

/**
 * A send ran out of its `deliveryTimeout` (KIP-91), or any retried operation out of its
 * `retry.maxTotalTime`; `cause` is the last error it met. Abortable: inside a transaction the
 * transaction has to be aborted, outside one the producer stays usable.
 */
export class KafkaJSDeliveryTimeout extends KafkaJSNonRetriableError {
  /** Transmission evidence for this delivery; absence makes no claim about delivery. */
  readonly outcome?: 'unsent' | 'unknown' 
  constructor(e: Error | string, options?: { cause?: Error; outcome?: 'unsent' | 'unknown' })
}

/** Local forced shutdown; transmission evidence makes no claim that an unknown write failed. */
export class KafkaJSProducerClosedError extends KafkaJSNonRetriableError {
  readonly outcome: 'unsent' | 'unknown'
  constructor(e: Error | string, options: { outcome: 'unsent' | 'unknown'; cause?: Error })
}

/**
 * A response frame was negative, too short, or larger than `maxResponseSize`, or could not be
 * processed (`reason: 'unreadable'`, with `size` null and the failure as `cause`). The connection
 * it arrived on is closed and every request on it fails with this error, which is retriable.
 */
export class KafkaJSInvalidFrameError extends KafkaJSConnectionError {
  readonly size: number | null
  readonly reason: 'negative' | 'too-short' | 'too-large' | 'unreadable'
  constructor(
    e: Error | string,
    options: {
      broker?: string
      size?: number | null
      reason: KafkaJSInvalidFrameError['reason']
      cause?: Error
    }
  )
}

/**
 * A Fetch record batch is corrupt or breaks a decoding bound; non-retriable. The partition is halted
 * (`consumer.partition_halted`).
 */
export class KafkaJSCorruptRecordError extends KafkaJSNonRetriableError {
  readonly reason:
    | 'length'
    | 'magic'
    | 'count'
    | 'control'
    | 'checksum'
    | 'decompressed-size'
    | 'decompression'
  /** The first offset of the batch as a decimal string, when it could be read. */
  readonly offset?: string
  /** Where `consumer.seek` goes to skip the batch; present only when a validated batch boundary exists. */
  readonly nextOffset?: string
  /** The codec of a compressed batch. */
  readonly codec?: 'gzip' | 'snappy' | 'lz4' | 'zstd'
  /** The bound in force: bytes for `decompressed-size` and `decompression`; for a `count`, records over the record ceiling or headers over the header ceiling. */
  readonly limit?: number
  constructor(
    e: Error | string,
    options: {
      reason: KafkaJSCorruptRecordError['reason']
      offset?: string
      nextOffset?: string
      codec?: KafkaJSCorruptRecordError['codec']
      limit?: number
      cause?: Error
    }
  )
}

/**
 * A record or a send cannot ever fit: its size is above `maxRequestSize` (checked on the encoded
 * frame where compression applies) or `bufferMemory`. Non-retriable. Carries the type and code of
 * the broker's own MESSAGE_TOO_LARGE so a check on either catches both; unlike a real broker
 * answer, this error is raised by the client. A refusal at admission writes none of the send; a
 * later refusal concerns only the particular refused write and, for a chunk that was already
 * transmitted, does not establish that the earlier attempts were unsent.
 */
export class KafkaJSRecordTooLargeError extends KafkaJSNonRetriableError {
  readonly type: 'MESSAGE_TOO_LARGE'
  readonly code: 10
  readonly reason: 'maxRequestSize' | 'bufferMemory'
  readonly scope: 'record' | 'send'
  readonly size: number
  readonly limit: number
  /** The record's topic; for a send that spans several topics, absent unless one topic caused it. */
  readonly topic?: string
  constructor(
    e: Error | string,
    options: {
      reason: KafkaJSRecordTooLargeError['reason']
      scope: KafkaJSRecordTooLargeError['scope']
      size: number
      limit: number
      topic?: string
      cause?: Error
    }
  )
}

/** An awaited rebalance callback failed: it threw, or its round ran out of time. Never retried. */
export class KafkaJSRebalanceListenerError extends KafkaJSNonRetriableError {
  readonly hook: 'onPartitionsRevoked' | 'onPartitionsAssigned' | 'onPartitionsLost'
  readonly reason: 'threw' | 'timeout'
  /** The original Error, or an Error normalized from a non-Error throw. */
  readonly cause: Error
  /** The exact thrown value. */
  readonly thrownValue: unknown
  constructor(
    e: Error | string,
    options: {
      hook: KafkaJSRebalanceListenerError['hook']
      reason: KafkaJSRebalanceListenerError['reason']
      cause: Error
      thrownValue?: unknown
    }
  )
}

/**
 * A classic-protocol rebalance chain with a cooperative assignor completed 20 rounds and another was
 * still required. Retriable: the default `restartOnFailure` policy restarts the consumer, and a
 * custom one receives this error itself. Classic eager chains and consumer-protocol (KIP-848)
 * groups have no round limit and never raise it.
 */
export class KafkaJSRebalanceNotConvergedError extends KafkaJSError {
  constructor(e: Error | string, options?: { cause?: Error })
}

/**
 * A topic came back under a new topic id (deleted and recreated). Reserved: no client of 3.0.0
 * raises it. When your handler throws it, `CRASH` reports `restart: false`, whatever
 * `restartOnFailure` returns.
 */
export class KafkaJSTopicRecreatedError extends KafkaJSNonRetriableError {
  readonly topic: string
  readonly previousTopicId: string
  readonly topicId: string
  readonly groupId: string | null
  constructor(
    e: Error | string,
    options: {
      topic: string
      previousTopicId: string
      topicId: string
      groupId?: string | null
      cause?: Error
    }
  )
}

/** No buffer memory became available within `maxBlockMs`, or too many sends were already waiting. Retriable. */
export class KafkaJSBufferExhaustedError extends KafkaJSError {
  readonly reason: 'timeout' | 'queue-full'
  readonly requested: number
  readonly available: number
  readonly capacity: number
  readonly waitedMs: number
  constructor(
    e: Error | string,
    options: {
      reason: KafkaJSBufferExhaustedError['reason']
      requested: number
      available: number
      capacity: number
      waitedMs: number
      cause?: Error
    }
  )
}

/**
 * An offset commit was refused because the consumer lost its group membership, or a handler or
 * retry outlived a rejoin. For a loss the broker reported, `type`, `code` and `helpUrl` are those
 * of the loss; a synthetic loss carries no `code`, and a stale handler has the `type`
 * `STALE_ASSIGNMENT` and no `code`. Test `instanceof KafkaJSCommitFailedError` and `reason`.
 * `cause` is the loss; it is absent for a stale handler and for a seek. Reason `stale-assignment`
 * also covers a handler commit of offsets for a batch fetched before a `consumer.seek()` of its
 * partition, with no rejoin: it does not by itself mean the group rebalanced. Under
 * `groupProtocol: 'consumer'` it also covers a commit built under a member epoch of 0 or below (a
 * member joining, or one that left the group). It is also the `cause` of the
 * `KafkaJSTransactionAbortableError` that refuses a transaction carrying offsets of such a batch.
 * Reason `assignment-refused` is reserved: this release never sets it. When a classic group member
 * refuses an assignment it cannot use, a later commit by a handler of the partitions it held is
 * refused with `stale-assignment`, or with `membership-lost` and the refusal as `cause`.
 */
export class KafkaJSCommitFailedError extends KafkaJSNonRetriableError {
  readonly reason:
    | 'membership-lost'
    | 'poll-interval-exceeded'
    | 'stale-assignment'
    | 'assignment-refused'
  readonly cause?: Error
  constructor(e: Error | string, options: { reason: KafkaJSCommitFailedError['reason']; cause?: Error })
}

export class KafkaJSOffsetOutOfRange extends KafkaJSProtocolError {
  readonly topic: string
  readonly partition: number
  constructor(e: KafkaJSProtocolErrorSource, metadata: KafkaJSOffsetOutOfRangeMetadata)
}

/**
 * JoinGroup answered `MEMBER_ID_REQUIRED`: `memberId` is the id the coordinator assigned. The
 * client joins again with it by itself.
 */
export class KafkaJSMemberIdRequired extends KafkaJSProtocolError {
  readonly memberId: string
  constructor(e: KafkaJSProtocolErrorSource | Error | string, options: { memberId: string })
}

export class KafkaJSAlterPartitionReassignmentsError extends KafkaJSProtocolError {
  readonly topic?: string
  readonly partition?: number
  constructor(e: KafkaJSProtocolErrorSource | Error | string, topic?: string, partition?: number)
}

/**
 * The broker refused to create `topic`. `admin.createTopics` throws one of these per refused topic
 * among the `errors` of a `KafkaJSAggregateError`.
 */
export class KafkaJSCreateTopicError extends KafkaJSProtocolError {
  readonly topic?: string
  readonly errorMessage: string | null
  constructor(e: KafkaJSProtocolErrorSource | Error | string, topicName?: string, errorMessage?: string | null)
}

export class KafkaJSNumberOfRetriesExceeded extends KafkaJSNonRetriableError {
  readonly stack: string
  readonly retryCount: number
  readonly retryTime: number
  constructor(e: Error | string, metadata: KafkaJSNumberOfRetriesExceededMetadata)
}

/**
 * A condition the client's own logic rules out: a bug in the client, to report. The message starts
 * with `Invariant violated:`, and `helpUrl` links a prefilled issue report.
 */
export class KafkaJSInvariantViolation extends KafkaJSNonRetriableError {
  constructor(e: Error | string)
}

/**
 * A variable-length integer ran past its 5 bytes while a response or record was decoded. Its
 * `name` is `'KafkaJSNonRetriableError'`.
 */
export class KafkaJSInvalidVarIntError extends KafkaJSNonRetriableError {
  constructor(e: Error | string, options?: { cause?: Error })
}

/**
 * A variable-length long ran past its 9 bytes while a response or record was decoded. Its `name`
 * is `'KafkaJSNonRetriableError'`.
 */
export class KafkaJSInvalidLongError extends KafkaJSNonRetriableError {
  constructor(e: Error | string, options?: { cause?: Error })
}

export class KafkaJSConnectionError extends KafkaJSError {
  readonly broker?: string
  /** The code of the Node.js error behind the failure, such as `'ECONNREFUSED'` */
  readonly code?: string
  constructor(e: Error | string, metadata?: KafkaJSConnectionErrorMetadata)
}

/**
 * A connection was closed under a request: the broker ended it, a request on it timed out, the
 * client disconnected it, or its pool was replaced before the request was sent. Retriable.
 * `broker` is `host:port`.
 */
export class KafkaJSConnectionClosedError extends KafkaJSConnectionError {
  readonly broker: string
  readonly host?: string
  readonly port?: number
  constructor(e: Error | string, options?: { host?: string; port?: number })
}

export class KafkaJSRequestTimeoutError extends KafkaJSError {
  readonly broker?: string
  readonly correlationId?: number
  readonly createdAt?: number
  readonly sentAt?: number
  readonly pendingDuration?: number
  constructor(e: Error | string, metadata?: KafkaJSRequestTimeoutErrorMetadata)
}

export class KafkaJSMetadataNotLoaded extends KafkaJSError {
  constructor(e: Error | string, metadata?: KafkaJSErrorMetadata)
}

export class KafkaJSTopicMetadataNotLoaded extends KafkaJSMetadataNotLoaded {
  readonly topic?: string
  constructor(e: Error | string, metadata?: KafkaJSTopicMetadataNotLoadedMetadata)
}

export class KafkaJSStaleTopicMetadataAssignment extends KafkaJSError {
  /** Absent when the error was built without metadata; the client's own errors carry it */
  readonly topic?: string
  /** Absent when the error was built without metadata; the client's own errors carry it */
  readonly unknownPartitions?: number[]
  constructor(e: Error | string, metadata?: KafkaJSStaleTopicMetadataAssignmentMetadata)
}

export class KafkaJSServerDoesNotSupportApiKey extends KafkaJSNonRetriableError {
  readonly apiKey?: number
  readonly apiName?: string
  constructor(e: Error | string, metadata?: KafkaJSServerDoesNotSupportApiKeyMetadata)
}

/** Why a cluster cannot run share groups for this client. */
export type ShareGroupsNotSupportedReason =
  | 'api-not-advertised'
  | 'api-version-range'
  | 'feature-disabled'
  | 'refused-by-broker'

/**
 * The cluster cannot run share groups for this client: it does not offer the APIs, offers only
 * versions this client does not implement (Kafka 4.1 shipped a preview), has `share.version` below
 * 1, or answered `UNSUPPORTED_VERSION`. Non-retriable.
 */
export class KafkaJSShareGroupsNotSupportedError extends KafkaJSServerDoesNotSupportApiKey {
  readonly reason: ShareGroupsNotSupportedReason
  /** The finalized level of `share.version` when the broker reported one, else `null`. */
  readonly shareVersion: number | null
  /**
   * The versions the broker advertised for `apiName`, as `[min, max]`, read from its cached versions
   * when the error is built; for a runtime answer (`refused-by-broker`) it is the range that answer
   * contradicted. `null` when the broker
   * did not advertise the API or no ranges were cached.
   */
  readonly brokerRange: [number, number] | null
  /**
   * The versions this client implements for `apiName`, as `[min, max]`. Set for every refusal the
   * client raises, a runtime answer included; `null` only for an error built by hand without it.
   */
  readonly clientRange: [number, number] | null
  constructor(
    e: Error | string,
    metadata: KafkaJSServerDoesNotSupportApiKeyMetadata & {
      reason: ShareGroupsNotSupportedReason
      shareVersion?: number | null
      brokerRange?: [number, number] | null
      clientRange?: [number, number] | null
    }
  )
}

/** Acknowledgements without confirmed success; a lost answer can leave the remote outcome unknown. For `unacknowledged`, thrown. */
export class KafkaJSShareAcknowledgementError extends KafkaJSError {
  readonly reason:
    | 'unacknowledged'
    | 'session-lost'
    | 'membership-lost'
    | 'not-sent'
    | 'rejected-by-broker'
  readonly topic: string
  readonly partition: number
  readonly ranges: Array<{ firstOffset: string; lastOffset: string }>
  /** For `rejected-by-broker`, the protocol error (usually `INVALID_RECORD_STATE`). */
  readonly cause?: Error
  constructor(
    e: Error | string,
    options: {
      reason: KafkaJSShareAcknowledgementError['reason']
      topic: string
      partition: number
      ranges: Array<{ firstOffset: string; lastOffset: string }>
      cause?: Error
    }
  )
}

export class KafkaJSBrokerNotFound extends KafkaJSError {
  constructor(e: Error | string, metadata?: KafkaJSErrorMetadata)
}

/** The consumer's fetch manager found no broker to fetch from. Retriable. */
export class KafkaJSNoBrokerAvailableError extends KafkaJSError {
  constructor()
}

export class KafkaJSPartialMessageError extends KafkaJSNonRetriableError {
  constructor(e: Error | string, options?: { cause?: Error })
  /**
   * @deprecated The Fetch decoder no longer sets it: a record-batch CRC32C mismatch (see
   * `checkCrcs`) is a `KafkaJSCorruptRecordError` with reason `checksum`.
   */
  crcMismatch?: boolean
}

export class KafkaJSSASLAuthenticationError extends KafkaJSNonRetriableError {
  constructor(e: Error | string, options?: { cause?: Error })
}

/**
 * The SASL OAUTHBEARER token provider failed in a way a later attempt may cure. Retried within the
 * retry budget; never a reason to rebootstrap. Fixed text and no `cause`: nothing the provider
 * threw is kept, except the diagnostic a shipped helper recorded for its own failure. A failure
 * retrying cannot cure is a `KafkaJSSASLAuthenticationError`.
 */
export class KafkaJSOAuthBearerProviderError extends KafkaJSError {
  constructor(e: Error | string)
}

export class KafkaJSGroupCoordinatorNotFound extends KafkaJSNonRetriableError {
  /** The last failure a broker's FindCoordinator request ended with, when there was one. */
  lastError?: Error
  constructor(e: Error | string, options?: { cause?: Error })
}

export class KafkaJSNotImplemented extends KafkaJSNonRetriableError {
  constructor(e: Error | string, options?: { cause?: Error })
}

export class KafkaJSTimeout extends KafkaJSNonRetriableError {
  constructor(e: Error | string, options?: { cause?: Error })
}

/** One written request that changes broker state and got no answer, and the items it carried. */
export interface UnknownOutcomeRequest {
  /** The API name, such as `'DeleteRecords'`. */
  readonly api: string
  readonly apiVersion: number
  /** Null when the request went to a bootstrap broker whose id is unknown. */
  readonly nodeId: number | null
  /** The named items, or null for a single-frame API or when the items could not be named. */
  readonly items: unknown[] | null
}

/**
 * An admin request that changes broker state was written and no answer arrived, so it may have
 * been applied. The client does not send it again. Never retried: check the state of the items in
 * `requests` before repeating the call.
 */
export class KafkaJSUnknownOutcomeError extends KafkaJSNonRetriableError {
  readonly outcome: 'unknown'
  readonly requests: UnknownOutcomeRequest[]
  /** The error that ended the first of those requests. */
  readonly cause?: Error
  constructor(e: Error | string, options?: { requests?: UnknownOutcomeRequest[]; cause?: Error })
}

export class KafkaJSLockTimeout extends KafkaJSTimeout {
  constructor(e: Error | string, options?: { cause?: Error })
}

export class KafkaJSUnsupportedMagicByteInMessageSet extends KafkaJSNonRetriableError {
  constructor(e: Error | string, options?: { cause?: Error })
}

export class KafkaJSDeleteGroupsError extends KafkaJSError {
  readonly groups: DeleteGroupsResult[]
  constructor(e: Error | string, groups?: KafkaJSDeleteGroupsErrorGroups[])
}

export class KafkaJSDeleteTopicRecordsError extends KafkaJSError {
  readonly partitions: KafkaJSDeleteTopicRecordsErrorPartition[]
  constructor(metadata: KafkaJSDeleteTopicRecordsErrorTopic)
}

export interface KafkaJSDeleteGroupsErrorGroups {
  groupId: string
  errorCode: number
  errorMessage?: string | null
  error: KafkaJSError
}

export interface KafkaJSDeleteTopicRecordsErrorTopic {
  topic?: string
  partitions: KafkaJSDeleteTopicRecordsErrorPartition[]
}

export interface KafkaJSDeleteTopicRecordsErrorPartition {
  partition: number
  /** The requested offset; undefined when the response row matched no requested partition */
  offset: string | undefined
  /** Rows are kept as passed, so a row can carry no error, or an explicit undefined */
  error?: KafkaJSError | null | undefined
}

export interface KafkaJSErrorMetadata {
  retriable?: boolean
  cause?: Error
  topic?: string
  partitionId?: number
  metadata?: PartitionMetadata
}

export interface KafkaJSOffsetOutOfRangeMetadata {
  topic: string
  partition: number
}

export interface KafkaJSNumberOfRetriesExceededMetadata {
  retryCount: number
  retryTime: number
}

export interface KafkaJSConnectionErrorMetadata {
  broker?: string
  code?: string
  /** Original failure, retained by identity. */
  cause?: Error
}

export interface KafkaJSRequestTimeoutErrorMetadata {
  broker?: string
  clientId?: string
  correlationId?: number
  createdAt?: number
  sentAt?: number
  pendingDuration?: number
}

export interface KafkaJSTopicMetadataNotLoadedMetadata {
  topic: string
}

export interface KafkaJSStaleTopicMetadataAssignmentMetadata {
  topic: string
  unknownPartitions: number[]
}

export interface KafkaJSServerDoesNotSupportApiKeyMetadata {
  apiKey: number
  apiName: string
  /** The broker's error, when the broker refused the request. */
  cause?: Error
}

export interface ClientTelemetryConfig {
  /** Broker telemetry opt-in; default false. A client factory overrides the Kafka default. */
  enableMetricsPush?: boolean
  /** Raw and transmitted metric-byte ceiling, default 1048576; integer 1..1048576. */
  telemetryMaxBytes?: number
}

export interface ClientInstanceIdOptions {
  /** Milliseconds to wait for an ID, default 60000; integer 0..2147483647. */
  timeout?: number
}

export interface ClientTelemetryMetricIdentity {
  name: string
  attributes?: Readonly<Record<string, string>>
}

export type ClientTelemetryMetric = ClientTelemetryMetricIdentity & {
  /** OTLP unit; default "1". */
  unit?: string
} & (
    | { type: 'gauge'; value: number }
    | { type: 'sum'; value: bigint }
  )

export interface ClientTelemetry {
  /** Stable canonical UUID; does not implicitly connect the client or enable telemetry. */
  clientInstanceId(options?: ClientInstanceIdOptions): Promise<string>
  /** Registers or updates a numeric snapshot; invalid input throws before mutation. */
  registerMetricForSubscription(metric: ClientTelemetryMetric): void
  /** Removes this identity; an absent valid identity is a no-op. */
  unregisterMetricFromSubscription(metric: ClientTelemetryMetricIdentity): void
}

export type KafkaJSTelemetryErrorReason =
  | 'disabled'
  | 'not-connected'
  | 'closed'
  | 'unsupported'
  | 'timeout'
  | 'stopped'
  | 'limit'

export class KafkaJSTelemetryError extends KafkaJSNonRetriableError {
  readonly reason: KafkaJSTelemetryErrorReason
  readonly apiKey?: number
  constructor(
    e: Error | string,
    options: { reason: KafkaJSTelemetryErrorReason; apiKey?: number; cause?: Error }
  )
}

/** One quota mutation; removal and assignment are exclusive. */
export type QuotaOperation = { key: string } & ({ remove: true; value?: never } | { value: number; remove?: false })

/** A caller-owned delegation token. HMAC is sensitive and never appears in diagnostics. */
export interface DelegationToken {
  tokenId: string; hmac: Buffer
  owner: { principalType: string; principalName: string }
  renewers: Array<{ principalType: string; principalName: string }>
  issueTimestampMs: string; expiryTimestampMs: string; maxTimestampMs: string
}
