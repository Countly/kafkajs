const fs = require('node:fs')
const { fileVersion, failure } = require('./tokenCache')

const limit = 1048576
const flags = fs.constants.O_RDONLY | fs.constants.O_NONBLOCK

// Match the opened file to the cache identity. Probe one extra byte for growth.
const allocate = (stat, version, stage) => {
  if (!stat.isFile()) throw failure(stage)
  if (stat.size > limit) throw failure(stage === 'file' ? 'file-token' : stage, {}, true)
  if (fileVersion(stat) !== version) throw failure(stage)
  return Buffer.alloc(Number(stat.size) + 1)
}

const readFile = async (path, version, stage) => {
  const file = await fs.promises.open(path, flags)
  try {
    const buffer = allocate(await file.stat({ bigint: true }), version, stage)
    let offset = 0
    while (offset < buffer.length) {
      const { bytesRead } = await file.read(buffer, offset, buffer.length - offset, null)
      if (!bytesRead) break
      offset += bytesRead
    }
    if (offset !== buffer.length - 1) throw failure(stage)
    return buffer.subarray(0, offset)
  } finally {
    await file.close()
  }
}

const readFileSync = (path, version) => {
  const fd = fs.openSync(path, flags)
  try {
    const buffer = allocate(fs.fstatSync(fd, { bigint: true }), version, 'key')
    let offset = 0
    while (offset < buffer.length) {
      const bytes = fs.readSync(fd, buffer, offset, buffer.length - offset, null)
      if (!bytes) break
      offset += bytes
    }
    if (offset !== buffer.length - 1) throw failure('key')
    return buffer.subarray(0, offset)
  } finally {
    fs.closeSync(fd)
  }
}

module.exports = { limit, readFile, readFileSync }
