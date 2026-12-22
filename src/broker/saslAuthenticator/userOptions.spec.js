const crypto = require('crypto')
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

  /**
   * A SCRAM-SHA-256 server (RFC 5802) that refuses a proof made with another password.
   * @param {Object<string, string>} passwords by user name
   * @returns {(fields: { authBytes: Buffer }) => { authBytes: Buffer }}
   */
  const scramServer = (passwords) => {
    const salt = Buffer.from('salt')
    const hmac = (key, data) => crypto.createHmac('sha256', key).update(data).digest()
    let clientFirst, serverFirst
    const reply = (message) => {
      if (message.startsWith('n,,')) {
        clientFirst = message.slice(3)
        const nonce = clientFirst.split(',r=')[1]
        return (serverFirst = `r=${nonce}server,s=${salt.toString('base64')},i=4096`)
      }
      const [withoutProof, proof] = message.split(',p=')
      const exchange = [clientFirst, serverFirst, withoutProof].join(',')
      const password = passwords[/^n=([^,]+)/.exec(clientFirst)[1]]
      const salted = crypto.pbkdf2Sync(password, salt, 4096, 32, 'sha256')
      const clientKey = hmac(salted, 'Client Key')
      const signature = hmac(crypto.createHash('sha256').update(clientKey).digest(), exchange)
      const expected = clientKey.map((byte, i) => byte ^ signature[i]).toString('base64')
      if (proof !== expected) return 'e=invalid-proof'
      return `v=${hmac(hmac(salted, 'Server Key'), exchange).toString('base64')}`
    }
    return ({ authBytes }) => ({ authBytes: Buffer.from(reply(authBytes.toString())) })
  }

  test('a PLAIN login keeps its values when the object changes after the handshake', async () => {
    const sasl = alice()
    cluster.answer('SaslHandshake', ({ mechanism }) => {
      Object.assign(sasl, { username: 'bob', password: 'two', authorizationIdentity: 'carol' })
      return { enabledMechanisms: [mechanism] }
    })
    await connect(sasl)
    await connect(sasl)
    expect(logins()).toEqual([ALICE, ['PLAIN', 'carol\0bob\0two']])
  })

  test('a SCRAM login keeps its values when the object changes between its two steps', async () => {
    const sasl = { ...alice(), mechanism: 'scram-sha-256' }
    const server = scramServer({ alice: 'one', bob: 'two' })
    cluster.answer('SaslAuthenticate', (fields) => {
      Object.assign(sasl, { username: 'bob', password: 'two' })
      return server(fields)
    })
    await connect(sasl)
    await connect(sasl)
    const sent = cluster.requests().filter(({ api }) => api === 'SaslAuthenticate')
    const users = sent.map(({ fields }) => /^n,,n=(\w+)/.exec(fields.authBytes.toString())?.[1])
    expect(users).toEqual(['alice', undefined, 'bob', undefined])
  })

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
