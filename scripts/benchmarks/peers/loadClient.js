const net = require('node:net')
const readline = require('node:readline')

/**
 * Connects to `LoadGenerator.java`. The load stops when this connection closes.
 * @param {string} address `host:port`
 * @returns {Promise<{ send: (line: string) => void, ask: (line: string) => Promise<object>,
 *   close: () => void }>} `ask` resolves to the generator's answer, `send` expects none
 */
const connectLoad = async (address) => {
  const [host, port] = address.split(':')
  const socket = net.connect(Number(port), host)
  await new Promise((resolve, reject) => {
    socket.once('connect', resolve)
    socket.once('error', reject)
  })
  socket.setNoDelay(true)

  const waiting = []
  readline.createInterface({ input: socket }).on('line', (line) => {
    const { resolve, reject } = waiting.shift()
    const answer = JSON.parse(line)
    if (answer.error) reject(new Error(`load generator: ${answer.error}`))
    else resolve(answer)
  })
  socket.on('error', () => {})
  socket.on('close', () => {
    for (const { reject } of waiting.splice(0)) reject(new Error('the load generator disconnected'))
  })

  return {
    send: (line) => socket.write(`${line}\n`),
    ask: (line) =>
      new Promise((resolve, reject) => {
        waiting.push({ resolve, reject })
        socket.write(`${line}\n`)
      }),
    close: () => socket.end(),
  }
}

module.exports = { connectLoad }
