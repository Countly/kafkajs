---
id: configuration
title: Client Configuration
---

The client must be configured with at least one broker. The brokers on the list are considered seed brokers and are only used to bootstrap the client and load initial metadata.

```javascript
const { Kafka } = require('@countly/kafkajs')

// Create the client with the broker list
const kafka = new Kafka({
  clientId: 'my-app',
  brokers: ['kafka1:9092', 'kafka2:9092']
})
```

## Client Id
A logical identifier of an application. Can be used by brokers to apply quotas or trace requests to a specific application. Example: `booking-events-processor`.

The [kafka documentation](https://kafka.apache.org/documentation/#design_quotasgroups) describes the `clientId` as:

> Client-id is a logical grouping of clients with a meaningful name chosen by the client application. The tuple (user, client-id) defines a secure logical group of clients that share both user principal and client-id. Quotas can be applied to (user, client-id), user or client-id groups.

It [also says](https://kafka.apache.org/documentation/#producerconfigs_client.id):

> `client.id`
>
> An id string to pass to the server when making requests. The purpose of this is to be able to track the source of requests beyond just ip/port by allowing a logical application name to be included in server-side request logging.

Therefore the `clientId` should be shared across multiple instances in a cluster or horizontally scaled application, but distinct for each application.

## Broker discovery

Normally KafkaJS will notice and react to broker cluster topology changes automatically, but in some circumstances you may want to be able to dynamically
fetch the seed brokers instead of using a statically configured list. In that case, `brokers` can be set to an async function that resolves to
a broker array:

```javascript
const kafka = new Kafka({
  clientId: 'my-app',
  brokers: async () => {
    // Example getting brokers from Confluent REST Proxy
    const clusterResponse = await fetch('https://kafka-rest:8082/v3/clusters', {
      headers: 'application/vnd.api+json',
    }).then(response => response.json())
    const clusterUrl = clusterResponse.data[0].links.self

    const brokersResponse = await fetch(`${clusterUrl}/brokers`, {
      headers: 'application/vnd.api+json',
    }).then(response => response.json())

    const brokers = brokersResponse.data.map(broker => {
      const { host, port } = broker.attributes
      return `${host}:${port}`
    })

    return brokers
  }
})
```

Note that this discovery mechanism is only used to get the initial set of brokers (i.e. the seed brokers). After successfully connecting to
a broker in this list, Kafka has its own mechanism for discovering the rest of the cluster.

### Resolving broker addresses

Each new connection resolves the broker's host name again and, with Node's default `autoSelectFamily`, tries every address the lookup returns, in turn, within the connection setup timeout. This is what Java's `client.dns.lookup=use_all_dns_ips` does, so there is no option for it. Each attempt but the last waits at most `net.getDefaultAutoSelectFamilyAttemptTimeout()` ms (250 ms on Node 22 and 24, 500 ms on Node 26). A custom `socketFactory` decides its own dialing.

Java's `resolve_canonical_bootstrap_servers_only` replaces each bootstrap host by the canonical names of its addresses, for example so that a Kerberos service principal names the real host. Pass `brokers` as an async function that does the same; it runs again whenever the client rebuilds its bootstrap list:

```javascript
const { promises: dns } = require('dns')

async function canonicalBrokers(bootstrap) {
  const resolved = await Promise.all(
    bootstrap.map(async (entry) => {
      const separator = entry.lastIndexOf(':')
      const host = entry.slice(0, separator)
      const port = entry.slice(separator + 1)
      const addresses = await dns.lookup(host, { all: true })
      return Promise.all(
        addresses.map(async ({ address }) => {
          const [name] = await dns.reverse(address).catch(() => [address])
          return `${name}:${port}`
        })
      )
    })
  )
  return resolved.flat()
}

const kafka = new Kafka({
  clientId: 'my-app',
  brokers: () => canonicalBrokers(['kafka.example.com:9093']),
})
```

An address without a reverse name stays an address, as in Java.

### `bootstrapResolveTimeout`

`bootstrapResolveTimeout` is an integer timeout in milliseconds, from 0 to 2147483647, with a default of `0` (disabled). A positive value makes the first connection wait until at least one bootstrap hostname resolves. The connection then dials the original hostname, preserving the TLS server name and the hostname passed to a custom `socketFactory`.

Each client owns its readiness check, and concurrent connection attempts share that check. It applies both to an explicit `connect()` and to initial metadata discovery, including `subscribe()` before `connect()`. If `brokers` is a dynamic function, its first returned, validated list is used for both the readiness check and the initial connection.

If the deadline expires, the check fails with a terminal `KafkaJSBootstrapResolutionError`. Later attempts on that client reject with the same error; create a new client to try again. Disconnect cancels a pending check, and the next connection attempt checks again. After the first readiness success, the check is never repeated, including on reconnect.

## SSL

The `ssl` option can be used to configure the TLS sockets. The options are passed directly to [`tls.connect`](https://nodejs.org/api/tls.html#tls_tls_connect_options_callback) and used to create the TLS Secure Context, all options are accepted.

```javascript
const fs = require('fs')

new Kafka({
  clientId: 'my-app',
  brokers: ['kafka1:9092', 'kafka2:9092'],
  ssl: {
    rejectUnauthorized: true,
    ca: [fs.readFileSync('/my/custom/ca.crt', 'utf-8')],
    key: fs.readFileSync('/my/custom/client-key.pem', 'utf-8'),
    cert: fs.readFileSync('/my/custom/client-cert.pem', 'utf-8')
  },
})
```

Keep certificate verification enabled in production. Setting `rejectUnauthorized: false` lets an untrusted server impersonate a broker. Use the CA that signed the broker certificate and a broker address covered by that certificate. The client `key` and `cert` are needed only for mutual TLS.

Refer to [TLS create secure context](https://nodejs.org/dist/latest-v8.x/docs/api/tls.html#tls_tls_createsecurecontext_options) for more information. `NODE_EXTRA_CA_CERTS` can be used to add custom CAs. Use `ssl: true` if you don't have any extra configurations and want to enable SSL.

## SASL

Kafka has support for using SASL to authenticate clients. The `sasl` option can be used to configure the authentication mechanism. Currently, KafkaJS supports `PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512`, and `AWS` mechanisms.

Note that the broker may be configured to reject your authentication attempt if you are not using TLS, even if the credentials themselves are valid. In particular, never authenticate without TLS when using `PLAIN` as your authentication mechanism, as that will transmit your credentials unencrypted in plain text. See [SSL](#ssl) for more information on how to enable TLS.

### Options

| option                    | description                                                                                                                                                                             | default |
| ------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------- |
| authenticationTimeout | Whole SASL exchange cap in ms, including a token callback or signer; integer 1..2147483647, legacy numeric string accepted. During setup the remaining readiness budget also applies. | `10000` |
| reauthenticationThreshold | When periodic reauthentication (`connections.max.reauth.ms`) is configured on the broker side, reauthenticate when `reauthenticationThreshold` milliseconds remain of the session lifetime, counted from when the final SASL request was written to the socket. A negative value counts as `0`: the session is renewed once it has ended. | `10000` |

### PLAIN/SCRAM Example

```javascript
new Kafka({
  clientId: 'my-app',
  brokers: ['kafka1:9092', 'kafka2:9092'],
  // authenticationTimeout: 10000,
  // reauthenticationThreshold: 10000,
  ssl: true,
  sasl: {
    mechanism: 'plain', // scram-sha-256 or scram-sha-512
    username: 'my-username',
    password: 'my-password'
  },
})
```

### OAUTHBEARER Example

Use `oauthBearer.clientCredentials`, `oauthBearer.jwtBearer` or `oauthBearer.fileToken` to build the existing callback with shared retrieval and refresh. `oauthBearer.signAssertion` supplies locally signed assertions. See [OAuth helpers and recipes](OAuth.md) for options, lifecycle, discovery, token exchange, mTLS and remote signing. The helper's default `maxRetryTime` is 8000 ms; keep the retrieval budget below `authenticationTimeout`, or raise the SASL timeout for a slower callback. Disconnect clients before closing a provider they share.

```javascript
new Kafka({
  clientId: 'my-app',
  brokers: ['kafka1:9092', 'kafka2:9092'],
  // authenticationTimeout: 10000,
  // reauthenticationThreshold: 10000,
  ssl: true,
  sasl: {
    mechanism: 'oauthbearer',
    oauthBearerProvider: async () => {
      // Use an unsecured token...
      const token = jwt.sign({ sub: 'test' }, 'abc', { algorithm: 'none' })

      // ...or, more realistically, grab the token from some OAuth endpoint

      return {
        value: token
      }
    }
  },
})
```

The `sasl` object must include a property named `oauthBearerProvider`, an
async function that is used to return the OAuth bearer token.

The OAuth bearer token must be an object with properties value and
(optionally) extensions, that will be sent during the SASL/OAUTHBEARER
request. The value must match the RFC 6750 `b64token` grammar,
`[-_~+/.a-zA-Z0-9]+=*` (the bare token, without a `Bearer ` prefix); anything
else fails the login before it is sent with a non-retriable
`KafkaJSSASLAuthenticationError` that never holds the value. Extension keys must be ASCII letters (`auth` is reserved) and values
non-empty strings of printable ASCII, space, tab, carriage return and line
feed; anything else fails the login before it is sent, naming a key only when
it is made of letters and never a value. The shipped helpers apply the same
rules when they are built.

A failing provider is reported by the client's own error, never by the error
the provider threw: a failure retrying cannot cure is a non-retriable
`KafkaJSSASLAuthenticationError`, any other is a retriable
`KafkaJSOAuthBearerProviderError`. A failure a shipped helper built adds the
helper's own diagnostic (stage, status, OAuth error code, endpoint origin) to
that text. See [OAuth helpers and recipes](OAuth.md).

`authorizationIdentity` (optional) is sent as the SASL authorization identity.
Apache Kafka accepts it only when it equals the token's principal name.

The implementation of the oauthBearerProvider must take care that tokens are
reused and refreshed when appropriate. An example implementation using
[`simple-oauth2`](https://github.com/lelylan/simple-oauth2) would look something
like the following:

```ts
import { AccessToken, ClientCredentials } from 'simple-oauth2'
interface OauthBearerProviderOptions {
  clientId: string;
  clientSecret: string;
  host: string;
  path: string;
  refreshThresholdMs: number;
}

const oauthBearerProvider = (options: OauthBearerProviderOptions) => {
  const client = new ClientCredentials({
    client: {
      id: options.clientId,
      secret: options.clientSecret
    },
    auth: {
      tokenHost: options.host,
      tokenPath: options.path
    }
  });

  let tokenPromise: Promise<string>;
  let accessToken: AccessToken;

  async function refreshToken() {
    try {
      if (accessToken == null) {
        accessToken = await client.getToken({})
      }

      if (accessToken.expired(options.refreshThresholdMs / 1000)) {
        accessToken = await accessToken.refresh()
      }

      const nextRefresh = accessToken.token.expires_in * 1000 - options.refreshThresholdMs;
      setTimeout(() => {
        tokenPromise = refreshToken()
      }, nextRefresh);

      return accessToken.token.access_token;
    } catch (error) {
      accessToken = null;
      throw error;
    }
  }

  tokenPromise = refreshToken();

  return async function () {
    return {
      value: await tokenPromise
    }
  }
};

const kafka = new Kafka({
  // ... other required options
  sasl: {
    mechanism: 'oauthbearer',
    oauthBearerProvider: oauthBearerProvider({
      clientId: 'oauth-client-id',
      clientSecret: 'oauth-client-secret',
      host: 'https://my-oauth-server.com',
      path: '/oauth/token',
      // Refresh the token 15 seconds before it expires
      refreshThreshold: 15000,
    }),
  },
})
```

### AWS IAM Example

```javascript
new Kafka({
  clientId: 'my-app',
  brokers: ['kafka1:9092', 'kafka2:9092'],
  // authenticationTimeout: 10000,
  // reauthenticationThreshold: 10000,
  ssl: true,
  sasl: {
    mechanism: 'aws',
    authorizationIdentity: 'AIDAIOSFODNN7EXAMPLE', // UserId or RoleId
    accessKeyId: 'AKIAIOSFODNN7EXAMPLE',
    secretAccessKey: 'wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY',
    sessionToken: 'WHArYt8i5vfQUrIU5ZbMLCbjcAiv/Eww6eL9tgQMJp6QFNEXAMPLETOKEN' // Optional
  },
})
```

For more information on the basics of IAM credentials and authentication, see the
[AWS Security Credentials - Access Keys](https://docs.aws.amazon.com/general/latest/gr/aws-sec-cred-types.html#access-keys-and-secret-access-keys) page.

Use of this functionality requires
[STACK's Kafka AWS IAM LoginModule](https://github.com/STACK-Fintech/kafka-auth-aws-iam), or a
compatible alternative to be installed on all of the target brokers.

In the above example, the `authorizationIdentity` must be the `aws:userid` of the AWS IAM
identity. Typically, you can retrieve this value using the `aws iam get-user` or `aws iam get-role`
commands of the [AWS CLI toolkit](https://aws.amazon.com/cli/). The `aws:userid` is usually listed
as the `UserId` or `RoleId` property of the response.

You can also programmatically retrieve the `aws:userid` for currently available credentials with the
[AWS SDK's Security Token Service](https://docs.aws.amazon.com/AWSJavaScriptSDK/latest/AWS/STS.html).

A complete breakdown can be found in the IAM User Guide's
[Reference on Policy Variables](https://docs.aws.amazon.com/IAM/latest/UserGuide/reference_policies_variables.html#policy-vars-infotouse).

### Use Encrypted Protocols

It is **highly recommended** that you use SSL for encryption when using `PLAIN` or `AWS`,
otherwise credentials will be transmitted in cleartext!

The client verifies the broker certificate by default (`rejectUnauthorized` stays `true` unless you set it), and checks it against the broker's host name, which it also sends as the TLS server name (SNI). An IP address is checked against the IP addresses the certificate lists. Set `ssl.servername` when the certificate names another host. TLS failures are a `KafkaJSConnectionError` whose `code` is Node's, for example `DEPTH_ZERO_SELF_SIGNED_CERT` or `ERR_TLS_CERT_ALTNAME_INVALID`.

A listener that requires a client certificate refuses a client without one. With TLS 1.3 the handshake may complete first and the refusal arrive with the first read: the connection then fails with a `KafkaJSConnectionError` whose `code` ends in `CERTIFICATE_REQUIRED`.

A plaintext client that reaches a TLS listener receives a TLS alert. The client refuses it as an oversized response frame, with a message that says the bytes look like a TLS alert. A TLS client that reaches a plaintext listener fails with its usual connection error, and the client logs one warning: "is this a TLS client on a plaintext port?".

### GSSAPI (Kerberos)

Install the optional peer with `npm install kerberos@7.0.0`. Ordinary imports and other mechanisms do not load it. If it is absent or the installed version differs from 7.0.0, the first GSSAPI authentication throws `KafkaJSNotImplemented` with this installation command. Version validation occurs before native initialization.

```javascript
const kafka = new Kafka({
  brokers: async () => ['broker.example.com:9192'],
  sasl: { mechanism: 'gssapi', serviceName: 'kafka', principal: 'client@EXAMPLE.COM' },
})
```

`serviceName` defaults to `kafka` and must be nonempty with no `@`, slash or NUL. `principal` is optional and must be nonempty without NUL when supplied. The service is `serviceName@connectedHost`. Return the broker's canonical principal hostname from an async brokers resolver; an IP literal may not identify that principal. The client does not rewrite DNS or the advertised broker addresses, so advertised names must also match their service principals.

Credentials come from the process environment: `KRB5_CONFIG` and a usable `KRB5CCNAME`, or a platform-supported client keytab through `KRB5_CLIENT_KTNAME`. No client password path is provided. Each authentication and reauthentication creates a fresh native context so renewed credentials can be used. Acquisition, context and exchange failures become sanitized `KafkaJSSASLAuthenticationError` messages with the mechanism, broker and stable stage: `exchange:<n>` names the nth context exchange and `exchange:final` the one that carries the layer reply. A failure that is a library error or a built-in programming error (`TypeError`, `RangeError`, `ReferenceError`, `SyntaxError`) adds ` cause=<class>`, and a protocol error also its `type` and `code`; no message text, token or broker string is added.

Arrange ticket renewal outside this library. In Kubernetes, mount the realm configuration and a shared ticket-cache volume into the application and a renewal sidecar; give the sidecar its own keytab secret and renewal policy, and give the application access to the resulting cache. Set KRB5_CONFIG/KRB5CCNAME before starting the client. The client runs no subprocess or renewal timer. Initial client-keytab acquisition is platform dependent; verify it in the deployment before relying on an empty or expired cache.

A custom `authenticationProvider` with mechanism `GSSAPI` overrides the built-in provider. The adapter negotiates authentication without a SASL security layer; use TLS for transport encryption when required.

### Custom Authentication Mechanisms

If an authentication mechanism is not supported out of the box in KafkaJS, a custom authentication
mechanism can be introduced as a plugin:

```js
{ 
  sasl: { 
      mechanism: <mechanism name>,
      authenticationProvider: ({ host, port, logger, saslAuthenticate }) => { authenticate: () => Promise<void> }
  }
}
```

See [Custom Authentication Mechanisms](CustomAuthenticationMechanism.md) for more information on how to implement your own
authentication mechanism.

## Consumer group identity

`groupId` is required for consumer subscription and group offset APIs. A consumer that only uses [manual assignment](Consuming.md#manual-assignment) may omit it or pass undefined; its offset state is private, automatic commits default to false and explicit autoCommit true rejects. Null, empty and non-string group IDs reject at construction. Configure this option on `kafka.consumer()`. Manual assignment uses no membership protocol, even when a group protocol option is configured.

## Rack-aware assignment and rebalance listeners

`rackAwareAssignment: true` on a consumer makes the local `range` assigner match replica racks within its quotas when this member leads the group. It needs `rackId` on the members and `broker.rack` on the brokers; the other local assigners ignore it, and the default is `false`. See [Consuming](Consuming.md#options).

`consumer.run({ rebalanceListener })` takes optional awaited `onPartitionsRevoked`, `onPartitionsAssigned` and `onPartitionsLost` hooks. It is a `run` option, not a constructor option, and it needs a group. See [Awaited rebalance listeners](Consuming.md#rebalance-listeners).

## Connection Timeout

A broker must become ready within one setup timeout, covering TCP, TLS, ApiVersions and SASL. With no explicit timeout, the base is 10000 ms and grows per address on consecutive physical setup failures, with ±20% jitter, up to `connectionTimeoutMax` (30000 ms). Any successful ready at that address resets the policy. A refused/reset connection still fails immediately; a blackholed node can take about 10, 20 and 30 seconds on successive attempts.

An explicit `connectionTimeout` without `connectionTimeoutMax` is flat with no jitter: `connectionTimeout: 1000` restores exactly the legacy flat timeout value. Setting a maximum opts into growth. A maximum alone uses base `Math.min(10000, connectionTimeoutMax)`. Every connection, the Fetch connection included, gets one setup budget covering TCP, TLS, ApiVersions and SASL.

| Option | Range and behavior | Default |
|---|---|---|
| connectionTimeout | Integer 1..2147483647 ms; legacy numeric string accepted. An explicit base alone stays flat. | 10000, growing |
| connectionTimeoutMax | Integer 1..2147483647 ms, at least an explicit base; number only. | 30000 unless a base alone is set |
| reconnectBackoff | Integer 0..2147483647 ms, number only; base alone is flat, 0 disables waits. | 50 |
| reconnectBackoffMax | Integer 0..2147483647 ms, at least its base; number only. | 1000 unless a base alone is set |

Reconnect waits are counted from a physical setup failure at that address, grow exponentially with ±20% jitter, and reset at ready. Explicit disconnect, retirement, idle close, caller timeout and credential rejection do not grow setup failure state. A caller's deadline can stop waiting while a shared physical setup continues to its own budget.

```js
const kafka = new Kafka({
  clientId: 'my-app',
  brokers: ['kafka1:9092', 'kafka2:9092'],
  connectionTimeout: 3000,
  connectionTimeoutMax: 30000,
  reconnectBackoff: 50,
  reconnectBackoffMax: 1000,
})
```

Invalid timeout/backoff values fail at construction with `KafkaJSInvalidConfigurationError` naming the option. The two legacy timeout options accept numeric strings; new options require numbers.

`connectionsMaxIdle` closes a connection after 540000 ms of inactivity by default. Set it to `0` to keep idle connections open as before. It accepts integers from 0 to 2147483647; `undefined` uses the default. Numeric strings, `null`, fractions and non-finite values are rejected at construction with `KafkaJSInvalidConfigurationError`. A request being authenticated or encoded, a queued request and an in-flight request prevent reaping, including a long-poll Fetch. The next request reconnects and renegotiates ApiVersions. The client keeps TCP keepalive. The default is below the default broker idle timeout; it does not guarantee which side closes first or eliminate close races.

## Admin

`kafka.admin({ apiTimeout })` sets the default end-to-end budget of admin operations, in milliseconds (default 60000). Each admin operation can override it. It must be an integer from 1 to 2147483647. See [Admin call deadlines](Admin.md#call-deadlines) for unknown mutation outcomes, unchanged retry limits and the distinction from broker-side `timeout`.

## Request Timeout

Time in milliseconds to wait for a successful request. The default value is: `30000`.

Consumer group liveness uses separate options. The classic `sessionTimeout` defaults to 45000 ms and must be an integer from 1 to 2147483647; `heartbeatInterval` defaults to 3000 ms and must be a positive integer below the session. The consumer protocol keeps broker-controlled liveness and rejects explicit classic timeout options. See the [consumer options](Consuming.md#options) for the warning, broker bounds, kept defaults and the explicit 30000 ms compatibility setting.

```javascript
new Kafka({
  clientId: 'my-app',
  brokers: ['kafka1:9092', 'kafka2:9092'],
  requestTimeout: 25000
})
```

A producer's explicit `deliveryTimeout` must be at least its `linger` (0 ms unless the producer sets another, see the [accumulator](Producing.md#accumulator)) plus this value - 30000 ms with both defaults - see [Delivery timeout](Producing.md#delivery-timeout).

The request timeout can be disabled by setting `enforceRequestTimeout` to `false`.

```javascript
new Kafka({
  clientId: 'my-app',
  brokers: ['kafka1:9092', 'kafka2:9092'],
  enforceRequestTimeout: false
})
```

Without the timeout, a broker that stops answering while its connection stays open holds a Metadata request forever. A consumer whose metadata is older than `metadataMaxAge` then pauses its fetches, and a producer starts no further background metadata refresh, so it notices new partitions only when a send error forces a refresh. See [Consuming](Consuming.md#options) and [Producing](Producing.md#options).

## Max In Flight Requests

`maxInFlightRequests`, available on `producer()` and `consumer()`, caps the number of
unacknowledged requests allowed on a broker connection before further requests are queued
client-side. The default is `5`, matching the Java client's
`max.in.flight.requests.per.connection`. Pass `null` to restore the previous unbounded behavior.

```javascript
kafka.producer({
  maxInFlightRequests: 1
})
```

An idempotent producer - the default - allows at most 5. A producer that did not ask for idempotence and passes more, or `null`, runs without it and logs one warning; with `idempotent: true` or a `transactionalId` the combination throws `KafkaJSInvalidConfigurationError`. See [Idempotence](Producing.md#idempotence).

## Queued requests and memory

Each broker connection keeps a queue of requests that wait to be written. The queue holds at most 10,000 waiting requests and 128 MiB of waiting request bytes per connection. A request that would pass either limit is not sent: it fails at once with a non-retriable `KafkaJSNonRetriableError` ("Pending request queue limit exceeded"). Neither limit has an option. A request waits there while the connection has `maxInFlightRequests` requests in flight, while a broker throttle asks the client to hold back, and, whatever `maxInFlightRequests` says, after a write the socket did not accept in full (`write()` returned `false`): nothing more is written on that connection until the socket drains. Node returns `false` once the socket's buffer reaches its high-water mark (Node's default for streams), so a request frame that large holds the next requests back for about one event-loop turn even on a healthy connection, and a broker that stops reading holds at most the high-water mark plus one request in the socket's buffer. A wait for the drain that lasts longer than `requestTimeout` closes the connection, as a request timeout does. A waiting request keeps its encoded frame and its promise in memory until it is written, answered or removed.

| Setting | What it bounds | What it does not bound |
|---|---|---|
| `requestTimeout` | How long a request that was written waits for its answer. Fetch, JoinGroup and SyncGroup use a longer timeout derived from their wait or rebalance time. | How long a request waits in the queue. The timer starts when the request is written, so a queued request is never timed out for waiting. |
| `maxInFlightRequests` | How many written requests wait for an answer on one connection. A write the socket did not accept in full also holds requests back until it drains, whatever this limit. | How many requests wait to be written, or how many bytes they hold. The fixed limits of the queue (10,000 requests, 128 MiB) bound those. |

With `enforceRequestTimeout: false`, a written request is not timed out either.

A finite budget ends the call that holds it: an admin call's `apiTimeout`, or the `retry.maxTotalTime` of the consumer calls that honour it (see [Default Retry](#default-retry)). A request made under such a budget is not written once the budget has passed. An admin call also removes its own unsent requests from the queue at that moment. A budget limits how long one call can wait. It does not limit how many calls you start, so it is not a memory limit.

### Bounding calls in your application

If your code can start many calls at once, for example one admin call for each incoming request, bound them yourself. The client does not.

1. Count the calls you started and have not seen settle. At your limit, stop creating calls: reject them, drop them, or hold them in a queue of your own with a fixed size.
2. Free a slot when the Kafka call itself settles. Never free it when your own timer fires.
3. Give every call a finite budget so that it does settle: `apiTimeout` on admin calls, `retry.maxTotalTime` for the consumer calls that honour it, and `disconnect({ timeout })` to close.

```javascript
const MAX_CALLS = 20
let active = 0

const admit = async (call) => {
  if (active >= MAX_CALLS) throw new Error('Too many Kafka calls in progress')
  active += 1
  try {
    return await call()
  } finally {
    active -= 1
  }
}

const topics = await admit(() => admin.listTopics({ apiTimeout: 10000 }))
```

`Promise.race([call, timer])` does not cancel a call. It only stops your code from waiting for it. The call keeps running. Its request stays queued until it is written, or until an admin call's budget removes it. A written request stays in flight until it is answered or `requestTimeout` ends it. If you free your slot when the race timer fires, the calls still running can exceed your limit. No call takes an `AbortSignal`.

`producer.send()` is bounded separately: the records of a send are charged against `bufferMemory`, and a send that does not fit waits at most `maxBlockMs` before it rejects (see [Memory](Producing.md#memory)). That bound counts the records of sends. It does not limit other requests on the same connections. A producer with `idempotent: false` and a `bufferMemory` above 128 MiB can reach the queue's byte limit; its sends then reject with the non-retriable queue error instead of `KafkaJSBufferExhaustedError`.

The `REQUEST_QUEUE_SIZE` instrumentation event reports how many requests wait on a connection (see [Instrumentation events](InstrumentationEvents.md)). Watch it to see the queue grow before it reaches its limit.

## Max Response Size

`maxResponseSize` is the response-size limit passed to every connection, in bytes, not counting
the four-byte length prefix. It is an integer from 4 to 2147483647 and defaults to 104857600
(100 MiB). It is not the consumer's `maxBytes`.

```javascript
new Kafka({
  clientId: 'my-app',
  brokers: ['kafka1:9092'],
  maxResponseSize: 104857600,
})
```

A value outside that range, or one that is not an integer, makes the constructor throw
`KafkaJSInvalidConfigurationError`.

A response frame that is negative, shorter than a correlation id or larger than the limit closes
its connection with `KafkaJSInvalidFrameError` (retriable; its `reason` is `negative`, `too-short`
or `too-large`) and fails every request on that connection; the next request opens a new one. Raise
`maxResponseSize` only for deliberately larger responses, such as a consumer `maxBytes` near the
limit or a very large metadata response. A consumer whose `maxBytes` is above the limit logs one
warning. Each connection can buffer up to this much, so the limit is not a memory ceiling for the
process.

A Fetch frame is at most `maxResponseSize` bytes, but a compressed record batch inside it may
decompress to far more. The consumer's `maxDecompressedBatchBytes` (1 GiB by default) bounds one
batch after decompression, for every codec; see
[Decompression bound](Consuming.md#decompression-bound).

Consumer Fetch byte settings are response targets, not a guarantee that every returned batch fits them. Kafka may return a first batch larger than `maxBytes` and `maxBytesPerPartition` so the consumer can make progress. Decoder safety limits remain independently enforced. A broker's ongoing long poll can delay a moved partition by up to `maxWaitTimeInMs` plus one round trip; changing a numeric Fetch concurrency cap is not required.

Incremental Fetch sessions are opt-in with `fetchSessions: true` on the consumer (default `false`); see [Fetch sessions](Consuming.md#fetch-sessions). They reduce repeated partition headers, while `maxResponseSize`, `maxBytes`, CRC checking and decompressed batch byte/record bounds still apply to every response.

A consumer's `maxBytes` is a response target and does not cap process memory. See [memory with large assignments](Consuming.md#large-assignment-memory) for the measurement method and available sizing observations. Account for oversized first batches, decompression, concurrent brokers and records retained by the application.

## Metadata recovery

`metadataRecoveryStrategy`, `metadataClusterCheck` and `metadataRecoveryRebootstrapTriggerMs`,
available on the `Kafka` constructor, control what the client does when it loses its view of the
cluster (KIP-899/KIP-1102, matching the Java client's `metadata.recovery.strategy` and
`metadata.recovery.rebootstrap.trigger.ms`) and whether it names the cluster it expects (KIP-1242).

```javascript
new Kafka({
  clientId: 'my-app',
  brokers: ['kafka1:9092', 'kafka2:9092'],
  metadataRecoveryStrategy: 'rebootstrap',
  metadataClusterCheck: true,
  metadataRecoveryRebootstrapTriggerMs: 300000,
})
```

- `metadataRecoveryStrategy`: `'rebootstrap'` (the default) or `'none'`. With `'rebootstrap'`, the
  client rebuilds its connections and metadata from the configured broker list when:
  1. metadata has been failing to refresh **continuously** for `metadataRecoveryRebootstrapTriggerMs`;
  2. a broker responds with `REBOOTSTRAP_REQUIRED` (protocol error code 129); or
  3. every broker the client currently knows about has become unreachable.

  Trigger 3 counts only connection failures: a broker that refuses the connection, times out
  while connecting, has a host name that does not resolve, closes the socket before it answers
  or sends an invalid frame. A broker that rejects the credentials, fails the TLS handshake or
  answers with any other error is reachable and never counts, because rebuilding from the same
  list cannot fix it. It fires only once metadata has succeeded since the last rebootstrap, and
  not when another caller connected a broker or received new metadata while the brokers were
  tried. That last-success condition is a deliberate difference from the Java client, which
  rebootstraps whenever no broker is available: a cluster that stays unreachable costs one
  rebootstrap per successful metadata answer, never one per retry, and trigger 1 covers a
  cluster that never answers.

  With `'none'`, none of the above happen: a `REBOOTSTRAP_REQUIRED` response surfaces as the
  non-retriable `KafkaJSProtocolError` it already is, restoring the pre-3.0 behavior. While the
  client looks for a broker to connect to (the discovery pass), it is one broker's failure, and
  the next known broker is tried. A call that picks among the known brokers itself, such as a
  coordinator lookup, fails at once with it, as with any error that is not a connection failure.

  The second trigger also covers ApiVersions v5, which Kafka 4.4 brokers offer (KIP-1242): once
  the client knows the cluster and a node, its ApiVersions request names the intended cluster id
  and node id together, and a broker that is not that node answers `REBOOTSTRAP_REQUIRED`.
  Bootstrap requests use no identity. `'none'` sends neither id and disables rebootstrap on
  `REBOOTSTRAP_REQUIRED`; a returned protocol error still fails the request. Older brokers answer
  the first request with `UNSUPPORTED_VERSION` and complete ApiVersions v4 negotiation.
- `metadataClusterCheck`: `true` (the default) or `false`. It decides whether ApiVersions v5 names
  the intended cluster id and node id once the client knows them. `false` names neither, so a
  Kafka 4.4 broker no longer answers `REBOOTSTRAP_REQUIRED` because the cluster or node differs.
  The other rebootstrap triggers stay on, and a `REBOOTSTRAP_REQUIRED` answer to any other request
  still triggers rebootstrap. Bootstrap requests and older brokers never carry an identity. The
  value must be a boolean; anything else throws `KafkaJSInvalidConfigurationError` from the
  constructor.

  | `metadataRecoveryStrategy` | `metadataClusterCheck` | Identity named in ApiVersions v5 |
  |---|---|---|
  | `'rebootstrap'` | `true` (default) | the intended cluster id and node id, once known |
  | `'rebootstrap'` | `false` | none |
  | `'none'` | `true` or `false` | none |

- `metadataRecoveryRebootstrapTriggerMs`: how long metadata must fail continuously before trigger
  1 above fires. Defaults to `300000` (5 minutes, matching the Java client). Must be an integer
  **≥ 1** — `0` is rejected rather than meaning "rebootstrap immediately": at `0` the trigger would
  fire on the very next failed attempt, and one unreachable cluster would produce a full teardown
  per metadata refresh instead of at most one per window.

"Continuously" means the client has not seen a single successful metadata response since the
first failure. The clock starts at the first metadata failure that follows a success and is
cleared by any success — so a client that has been idle for a while (nothing refreshes metadata
until it is stale) and then hits one transient failure, such as a rolling restart or a leader
election, does **not** rebootstrap; it only rebootstraps once the failures are back-to-back for
the whole window.

A rebootstrap replaces the seed broker, then in one step forgets the cached metadata and the broker
table, starts closing every old connection in the background without waiting for it, and resets
the recovery clock. The replaced connections take no new request and drain in the background: a
request already written to an old connection can still complete, and can still succeed, when the
broker answers within `requestTimeout`, and is rejected with `KafkaJSConnectionClosedError` when the
connection closes first. The *next* request the caller makes goes through the caller's normal retry
path (the producer's or consumer's own `retry` configuration) against the rebuilt cluster — it is
not itself a source of message loss, but a producer created with `idempotent: false` can duplicate
records the broker had already appended when a produce is retried.

A metadata answer or failure that arrives after the rebootstrap, for a refresh sent
before it, changes no cached metadata, no broker table and no recovery clock, starts no further
rebootstrap, and the refresh rejects with a retriable `KafkaJSConnectionError` ("Metadata refresh
was overtaken by a rebootstrap"). A caller that refused first (a lifecycle close or a deadline)
keeps its own error. A `REBOOTSTRAP_REQUIRED` answer to the refresh's own request ends the same
way once the rebootstrap it started has worked; if that rebootstrap fails, the refresh rejects with
its failure. When a known broker answers `REBOOTSTRAP_REQUIRED` while the client looks for a broker
to connect to, the client tries no other known broker: it rebootstraps and, when that worked (or
another rebootstrap worked since the call began), goes on once to the new bootstrap connection; the
answer is the error only when no rebootstrap worked, or when the new bootstrap connection answers
it too. A refresh whose answer was accepted just before the rebootstrap
stops installing at the rebootstrap and rejects the same way, but what it already did before (for
example a `TOPIC_RECREATED` event or a dropped producer topic) stays done. A refresh started after a
rebootstrap never shares a request with one started before it. The client does not resend the
overtaken request itself. A consumer whose startup is overtaken crashes with this retriable error
and restarts by its restart policy. Many admin calls and `consumer.subscribe()` reject with it at
once, so call them again (a `subscribe()` with a pattern keeps its previous subscription). Producer
sends retry it within their retry settings, so with `retry: { retries: 0 }` the send fails and must
be made again. A producer created with `idempotent: false` can still duplicate records when a send
that was already appended is retried.

Not covered in 3.0.0: coordinator lookups, lookups by topic id, `assign()`, offset lookups and the
leader hints carried in Produce and Fetch answers can still act on an answer from before a
rebootstrap until the next metadata refresh replaces it. If the old cluster is still reachable,
such an answer can send a later request there, and a write or offset commit that succeeds there
stays. A broker chosen just before a rebootstrap can be handed to a caller; its request may fail
with a retriable connection error or may still succeed on the old cluster.

Each replaced connection drains on its own for at most `requestTimeout`, counted from when it was
replaced. The same holds for the connections a metadata refresh replaces: a broker whose address
moved, one the answer no longer lists, and a replaced connection pool. A client `disconnect()`
started meanwhile closes these connections too. Without a close timeout it waits, alongside its
current connections, for what is left of that bound on the slowest of them, so at most
`requestTimeout`; a shorter close timeout closes them sooner, and a timeout of 0 at once. This is
only the transport part of a close; stopping, leaving the group and the final telemetry push come on
top. Closing one of these connections can fail, for example when a custom socket's `destroy()`
throws. A failure of the background drain is logged. A failure of the close the `disconnect()`
itself starts on them is reported once every drain it waits for has settled, as a failure on a
current connection is: a consumer's `disconnect()` rejects with it unless its timeout forced the
close, an admin client's `disconnect()` without a timeout and the share consumer's `disconnect()`
reject with it, and a producer's `disconnect()` or an admin `disconnect({ timeout })` logs it and
resolves.

SASL authentication state (the blackout applied after a rejected credential) is preserved across a
rebootstrap, and a SASL authentication failure is never a rebootstrap trigger — a rejected
credential means the broker is reachable and fine, only this client's credentials are bad, which no
rebootstrap can fix.

A rebootstrap trusts the configured broker list. If that list now leads to a different Kafka
cluster, the client installs the new cluster's metadata without noticing the change, and a consumer
keeps the positions it held on the old cluster: it may fetch from the new cluster at those offsets
before it rejoins its group or is reassigned there, and a consumer that uses `assign()` may keep
doing so for as long as it keeps those positions. Point the broker list of a running client only at
brokers of the same cluster.

## Default Retry

The `retry` option can be used to set the configuration of the retry mechanism, which is used to retry connections and API calls to Kafka (when using producers or consumers).

The retry mechanism uses a randomization function that grows exponentially.
[Detailed example](RetryDetailed.md)

If the max number of retries is exceeded the retrier will throw `KafkaJSNumberOfRetriesExceeded` and interrupt. Producers will bubble up the error to the user code; Consumers will wait the retry time attached to the exception (it will be based on the number of attempts) and perform a full restart.

__Available options:__

The defaults below apply to the general retrier, including transaction control requests,
admin and consumer calls. Producer delivery retries instead default to 2147483647 retries,
with a 100 ms initial backoff and a 1000 ms cap, bounded by the delivery deadline.
Explicit retry settings override these defaults key by key; see [Producer retry](Producing.md#retry).

| option              | description                                                                                                             | default             |
| ------------------- | ----------------------------------------------------------------------------------------------------------------------- | ------------------- |
| maxRetryTime        | Maximum wait time for a retry in milliseconds                                                                           | `30000`             |
| initialRetryTime    | Initial value used to calculate the retry in milliseconds (This is still randomized following the randomization factor) | `300`               |
| factor              | Randomization factor                                                                                                    | `0.2`               |
| multiplier          | Exponential factor                                                                                                      | `2`                 |
| retries             | Max number of retries per call                                                                                          | `5`                 |
| maxTotalTime | Deadline in ms for one call, from its first attempt: when the wait before the next attempt would end past it, the call rejects with `KafkaJSDeliveryTimeout`, whose `cause` is the last attempt's error. Running out of `retries` first still rejects with `KafkaJSNumberOfRetriesExceeded`. An integer from 1 to 2147483647. A producer's `deliveryTimeout` (120000 ms unless set) sets it for that producer's sends; the producer's own `maxTotalTime`, if you set one, is used when it sets no `deliveryTimeout`. Producer sends and transaction retries, the consumer group's join and sync, admin calls, and the client's connect, metadata and coordinator lookups honour it as a budget checked between attempts. `consumer.commitOffsets()`, `consumer.committed()`, `consumer.position()` and `consumer.describeGroup()` additionally enforce one deadline from public entry, including a held first lookup or response, and reject with `KafkaJSDeliveryTimeout` on expiry; unset keeps their prior behavior. The consumer's fetch loop (with the auto-commits made inside it) ignores it, because the loop runs as one operation for as long as `run()` lasts: a coordinator lookup of the loop that the deadline ends is ridden out like the error it gave up on; so do the consumer-protocol heartbeat backoff and position validation, which uses its own fixed retry budget | none (no deadline) |
| restartOnFailure    | Only used in consumer. See [`restartOnFailure`](#restartonfailure)                                                      | none (restart on retriable errors only) |

Consumer disconnect has a separate optional timeout, an integer from 0 to 2147483647 milliseconds. Invalid timeout rejects with KafkaJSInvalidConfigurationError before cleanup. It bounds captured-run cleanup and is independent of retry.maxTotalTime and request-timeout enforcement. Zero starts no final commit or leave; omission retains natural waiting. See [Leaving the group on disconnect](Consuming.md#leaving-the-group). No universal consumer API timeout or default Java-style timeout is added.

Example:

```javascript
new Kafka({
  clientId: 'my-app',
  brokers: ['kafka1:9092', 'kafka2:9092'],
  retry: {
    initialRetryTime: 100,
    retries: 8
  }
})
```

### `restartOnFailure`

An async function that will be invoked after the consumer exhausts all retries, to decide whether or not to restart the consumer (essentially resetting `consumer.run`). This can be used to, for example, cleanly shut down resources before crashing, if that is preferred. The function will be passed the error, which allows it to decide based on the type of error whether or not to exit the application or allow it to restart.

A fenced static instance and a fatal membership error under the consumer protocol never restart, even if `restartOnFailure` returns `true`. A duplicate `groupInstanceId` must be removed, or the rejected membership configuration, authorization or broker capability must be corrected first. Other terminal errors retain the callback policy.

A heartbeat whose coordinator lookup a broker refused (a group authorization failure, or a login rejected while the lookup connects) is reported as a crash under both group protocols when it is still unresolved at the fetch loop's next step (a heartbeat of the same membership that the coordinator accepts first cancels it): by default it does not restart, and this function is called with it once. Returning `true` starts a new run, unless the consumer is stopped before this function settles, so fix the ACL or credentials first; a heartbeat answered `GROUP_AUTHORIZATION_FAILED` by a consumer-protocol coordinator stays a fatal membership error that never restarts (see [Consuming](Consuming.md#membership-errors)).

For a classic consumer, a lost broker connection or a moved group coordinator on its own requests is not a terminal death while it lasts less than `sessionTimeout`: the consumer retries it without crashing and without calling this function (see [Membership errors during rebalance](Consuming.md#membership-errors)). An error from your handler still counts against `retry.retries`. So does a failure during the join of a consumer with `groupProtocol: 'consumer'`. The requests of that consumer's running fetch loop are different: it retries a lost connection, a request timeout or a moved, unavailable or loading coordinator on them without spending `retry.retries` and without a time limit. That ends when the requests succeed again, the coordinator reports the membership lost, a handler overruns `maxPollInterval` or you stop the consumer. See [Choosing a server-side assignor](Consuming.md#choosing-a-server-side-assignor).

The function has the following signature: `(error: Error) => Promise<boolean>`

* If the promise resolves to `true`: the consumer will restart
* If the promise resolves to `false`: the consumer will **not** restart
* If the promise rejects: the consumer will restart
* If `consumer.disconnect()` (or `stop()`) is called while the callback is still deciding: the consumer will **not** restart, whatever the callback returns
* If there is no `restartOnFailure` provided: the consumer restarts on retriable errors and stops on non-retriable ones (the previous default behavior, unchanged for callers who don't set the callback)

When `restartOnFailure` is provided, it is authoritative for **every** terminal death of the consumer, retriable or not — this is a deliberate change from earlier versions, where the callback was only consulted for retriable errors. If you need to tell retriable and non-retriable errors apart inside the callback, inspect the error passed to it (for example `error.retriable` or `error.name === 'KafkaJSNumberOfRetriesExceeded'`).

## Offset reset policy

Offset reset policy is configured per subscribe call, rather than in the Kafka constructor. See [fromBeginning](Consuming.md#from-beginning) for earliest, latest, none and by_duration, their explicit fromBeginning conflicts and runtime validation. The duration declaration requires TypeScript 4.1 or later.

## Logging

KafkaJS has a built-in `STDOUT` logger which outputs JSON. It also accepts a custom log creator which allows you to integrate your favorite logger library. There are 5 log levels available: `NOTHING`, `ERROR`, `WARN`, `INFO`, and `DEBUG`. `INFO` is configured by default.

##### Log level

```javascript
const { Kafka, logLevel } = require('@countly/kafkajs')

const kafka = new Kafka({
  clientId: 'my-app',
  brokers: ['kafka1:9092', 'kafka2:9092'],
  logLevel: logLevel.ERROR
})
```

To override the log level after instantiation, call `setLogLevel` on the individual logger.

```javascript
const { Kafka, logLevel } = require('@countly/kafkajs')

const kafka = new Kafka({
  clientId: 'my-app',
  brokers: ['kafka1:9092', 'kafka2:9092'],
  logLevel: logLevel.ERROR
})
kafka.logger().setLogLevel(logLevel.WARN)

const producer = kafka.producer(...)
producer.logger().setLogLevel(logLevel.INFO)

const consumer = kafka.consumer(...)
consumer.logger().setLogLevel(logLevel.DEBUG)

const admin = kafka.admin(...)
admin.logger().setLogLevel(logLevel.NOTHING)
```

The environment variable `KAFKAJS_LOG_LEVEL` can also be used and it has precedence over the configuration in code, example:

```sh
KAFKAJS_LOG_LEVEL=info node code.js
```

> Note: for more information on how to customize your logs, take a look at [Custom logging](CustomLogger.md)

## Custom socket factory

To allow for custom socket configurations, the client accepts an optional `socketFactory` property that will be used to construct
any socket.

`socketFactory` should be a function that returns an object compatible with [`net.Socket`](https://nodejs.org/api/net.html#net_class_net_socket) (see the [default implementation](../src/network/socketFactory.js)).

```javascript
const { Kafka } = require('@countly/kafkajs')

// Example socket factory setting a custom TTL
const net = require('net')
const tls = require('tls')

const myCustomSocketFactory = ({ host, port, ssl, onConnect }) => {
  const socket = ssl
    ? tls.connect(
        Object.assign({ host, port }, ssl),
        onConnect
      )
    : net.connect(
        { host, port },
        onConnect
      )

  socket.setKeepAlive(true, 30000)

  return socket
}

const kafka = new Kafka({
  clientId: 'my-app',
  brokers: ['kafka1:9092', 'kafka2:9092'],
  socketFactory: myCustomSocketFactory,
})
```

### Proxy support

Support for proxying traffic can be implemented with a custom socket factory. In the example
below we are using [proxy-chain](https://github.com/apify/proxy-chain) to integrate with the
proxy server, but any other proxy library can be used as long as the socket factory interface
is implemented.

```javascript
const tls = require('tls')
const net = require('net')
const { createTunnel, closeTunnel } = require('proxy-chain')

const socketFactory = ({ host, port, ssl, onConnect }) => {
  const tunnel = new net.Socket()
  // `tls.connect` verifies the broker's certificate; a bare `new tls.TLSSocket()` does not.
  const socket = ssl
    ? tls.connect({ servername: net.isIP(host) ? '' : host, ...ssl, host, socket: tunnel }, onConnect)
    : tunnel.once('connect', onConnect)

  createTunnel(process.env.HTTP_PROXY, `${host}:${port}`)
    .then((tunnelAddress) => {
      const close = () => closeTunnel(tunnelAddress, true).catch(() => {})
      if (socket.destroyed) return close()
      socket.once('close', close)
      const [tunnelHost, tunnelPort] = tunnelAddress.split(':')
      tunnel.setKeepAlive(true, 60000)
      tunnel.connect({ host: tunnelHost, port: Number(tunnelPort) })
    })
    .catch((error) => socket.destroy(error))

  return socket
}
```

If you copied an earlier version of this example, from this package or from kafkajs 2.x, replace it: it used `new tls.TLSSocket()`, which does not verify the broker's certificate. The passwords, tokens and keys that your clients logged in with through it may have been exposed, so replace those too.

## Telemetry transport cost

The internal telemetry transport can use one additional broker connection per
client, including its TLS and SASL authentication. It sends interval-driven
GetTelemetrySubscriptions and PushTelemetry traffic on a dedicated queue. Both
negotiated APIs and a successful runtime handshake are required. Missing exporter
and no matching CLIENT_METRICS resource are different outcomes: the former is
dormant, while the latter polls without Push. Foreground operations retain their
original results and errors. See [Client Telemetry options](#client-telemetry-options)
and [Client Telemetry](ClientTelemetry.md).

## Client telemetry options

`enableMetricsPush` defaults to `false`; it is boolean only. `telemetryMaxBytes` defaults to `1048576` and accepts integers from 1 through 1048576. Both options apply to Kafka, producer, consumer, admin and shareConsumer. Each factory inherits an omitted/undefined root value; explicit true/false or an explicit byte limit overrides it. Null and other invalid values reject with `KafkaJSInvalidConfigurationError` before construction, even when disabled. Options are copied; later caller mutation cannot change them.

Enabling telemetry can open one additional authenticated broker connection per returned client. Unsupported brokers leave foreground operations usable. There is no relationship to consumer maxBytes, maxResponseSize or decompression limits. See [Client Telemetry](ClientTelemetry.md) for the getter, registration, limits, disclosure and disable/timeout-zero escapes.
