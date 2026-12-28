const fs = require('node:fs')

const sectionFor = (changelog, version) => {
  const sections = changelog.split(/(?=^## )/m)
  const matches = sections.filter((section) => {
    const [heading] = section.split(/\r?\n/, 1)
    return heading === `## ${version}` || heading.startsWith(`## ${version} `)
  })
  if (matches.length !== 1 || !matches[0].trim().includes('\n')) {
    throw new Error(`Expected one nonempty CHANGELOG.md section for ${version}`)
  }
  return matches[0].trimEnd()
}

if (require.main === module) {
  const { VERSION, INTEGRITY, SHASUM, PREVIOUS_TAG, GITHUB_REPOSITORY, GITHUB_RUN_ID } = process.env
  if (!INTEGRITY || !SHASUM || !PREVIOUS_TAG) throw new Error('Incomplete release metadata')
  const repo = `https://github.com/${GITHUB_REPOSITORY}`
  const changes = sectionFor(fs.readFileSync('CHANGELOG.md', 'utf8'), VERSION)
  console.log(`${changes}

Install with \`npm install @countly/kafkajs@${VERSION}\`.

- [npm package](https://www.npmjs.com/package/@countly/kafkajs/v/${VERSION})
- Integrity: \`${INTEGRITY}\`
- SHA-1: \`${SHASUM}\`
- [Release run](${repo}/actions/runs/${GITHUB_RUN_ID})
- [Compare ${PREVIOUS_TAG} to v${VERSION}](${repo}/compare/${PREVIOUS_TAG}...v${VERSION})`)
}

module.exports = { sectionFor }
