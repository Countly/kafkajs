// Keep the ordered fast path. Index the response once on the first mismatch,
// preserving the first matching result if a partition appears twice.
module.exports = (results) => {
  let byPartition
  return (index, { topic, partition }) => {
    const result = results[index]
    if (result?.topicName === topic && result.partition === partition) return result
    if (!byPartition) {
      byPartition = new Map()
      for (const entry of results) {
        const key = `${entry.topicName}:${entry.partition}`
        if (!byPartition.has(key)) byPartition.set(key, entry)
      }
    }
    return byPartition.get(`${topic}:${partition}`)
  }
}
