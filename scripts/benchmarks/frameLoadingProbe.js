/**
 * Preloaded into every measured process: writes which files the process had loaded, and what it had
 * running, to `.loaded.json` in its working directory when it exits. It does nothing in between.
 */
const fs = require('fs')
const path = require('path')

const root = process.cwd() + path.sep
const before = {
  files: Object.keys(require.cache).length - 1,
  resources: process.getActiveResourcesInfo(),
  listeners: process.eventNames().map(String),
}

process.on('exit', () => {
  const files = Object.keys(require.cache)
    .filter((file) => file !== __filename)
    .map((file) => (file.startsWith(root) ? file.slice(root.length) : file))
    .sort()
  fs.writeFileSync(`${root}.loaded.json`, JSON.stringify({ before, files }))
})
