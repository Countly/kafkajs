const { Kafka } = require('../../..')
const Encoder = require('../../protocol/encoder')
const { createScriptedCluster } = require('../../../testHelpers/scriptedCluster')

describe('Broker > SASLAuthenticator > the sasl object of the user', () => {
  const alice = () => ({ mechanism: 'plain', username: 'alice', password: 'one' })
  const ALICE = ['PLAIN', '\0alice\0one']
  let cluster, admins

  beforeEach(() => {
    admins = []
    cluster = createScriptedCluster({
      nodes: [{ id: 0, host: 'node', port: 9092 }],
      profile: 'sasl',
    })
    cluster.answer('SaslHandshake', ({ mechanism }) => ({ enabledMechanisms: [mechanism] }))
    cluster.answer('SaslAuthenticate', () => ({ authBytes: Buffer.alloc(0) }))
  })
  afterEach(async () => {
    await Promise.all(admins.map((admin) => admin.disconnect()))
    cluster.assertClean()
  })

  /** Connects one client. @param {object} sasl @returns {Promise<object>} its connected admin */
  const connect = async (sasl) => {
    const admin = new Kafka(cluster.kafkaOptions({ sasl, retry: { retries: 0 } })).admin()
    admins.push(admin)
    await admin.connect()
    return admin
  }

  /** @returns {Array<[string, string]>} the mechanism and the first bytes of every login, in order */
  const logins = () => {
    const sent = (api) => cluster.requests().filter((request) => request.api === api)
    const bytes = sent('SaslAuthenticate').map(({ fields }) => fields.authBytes.toString())
    return sent('SaslHandshake').map(({ fields }, i) => [fields.mechanism, bytes[i]])
  }

  /** A provider written as a method, which sends the token of the object it is called on. */
  const custom = (mechanism) => ({
    mechanism,
    token: 'own-token',
    receivers: [],
    authenticationProvider({ saslAuthenticate }) {
      this.receivers.push(this)
      const request = { encode: () => new Encoder().writeBytes(this.token).buffer }
      return { authenticate: () => saslAuthenticate({ request }) }
    },
  })

  test.each([
    ['an ordinary', (sasl) => sasl],
    ['a frozen', Object.freeze],
  ])('two clients share %s object and leave it unchanged', async (_, make) => {
    const sasl = make(alice())
    await connect(sasl)
    await connect(sasl)
    expect(logins()).toEqual([ALICE, ALICE])
    expect(sasl).toEqual(alice())
  })

  test.each([
    ['PLAIN', 'plain', /^\0bob\0two$/],
    ['SCRAM-SHA-256', 'scram-sha-256', /^n,,n=bob,r=[^\0]+$/],
  ])(
    'a copy changed to other %s credentials logs in with those',
    async (name, mechanism, bytes) => {
      const used = alice()
      await connect(used)
      // The scripted broker does not finish a SCRAM exchange, so that login ends after its first message.
      await connect({ ...used, mechanism, username: 'bob', password: 'two' }).catch(() => {})
      expect(logins()).toEqual([ALICE, [name, expect.stringMatching(bytes)]])
    }
  )

  test.each(['PLAIN', 'OWN'])(
    'a provider of the user is called on its own object under the mechanism name %s',
    async (mechanism) => {
      const sasl = custom(mechanism)
      await connect(sasl)
      expect(logins()).toEqual([[mechanism, 'own-token']])
      expect(sasl.receivers).toHaveLength(1)
      expect(sasl.receivers[0]).toBe(sasl)
    }
  )

  test.each([
    ['a built-in provider', alice, ALICE],
    ['a provider of the user', () => custom('PLAIN'), ['PLAIN', 'own-token']],
  ])('re-authentication on a live connection keeps %s', async (_, make, login) => {
    // The whole session lies within the threshold, so every later request re-authenticates first.
    cluster.answer('SaslAuthenticate', () => ({
      authBytes: Buffer.alloc(0),
      sessionLifetimeMs: '10000',
    }))
    const admin = await connect(make())
    const before = logins().length
    await admin.listTopics()
    expect(logins().length).toBeGreaterThan(before)
    expect(logins()).toEqual(logins().map(() => login))
    expect(cluster.sockets()).toHaveLength(1)
  })
})
