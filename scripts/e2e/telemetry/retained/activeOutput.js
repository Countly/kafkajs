'use strict'

const { gzipSync, gunzipSync } = require('node:zlib')

/**
 * Compresses the census evidence after the final mark. Repeated heap space names, late module
 * paths and native job fields otherwise compete for space in the bounded stdout stream.
 * @param {object} readings complete active diagnostic
 * @returns {object} plain receipt identity, eligibility and coverage plus lossless JSON evidence
 */
const packActiveReadings = (readings) => {
  const { manifest, uuid, diagnostic, acceptanceEligible, activeCensus, ...evidence } = readings
  return {
    manifest,
    uuid,
    diagnostic,
    acceptanceEligible,
    activeCensus,
    censusGzip: gzipSync(JSON.stringify(evidence)).toString('base64'),
  }
}

/**
 * Restores the original readings for result.json and replay, after MemoryOutput checks the wire.
 * @param {object} readings parsed census message, including older plain JSON
 * @returns {object} original diagnostic evidence
 * @throws {Error} on corrupt, conflicting or oversized compressed evidence
 */
const unpackActiveReadings = (readings) => {
  if (!Object.hasOwn(readings, 'censusGzip')) return readings
  const { censusGzip, ...header } = readings
  if (typeof censusGzip !== 'string') throw new Error('invalid census encoding')
  const bytes = Buffer.from(censusGzip, 'base64')
  if (bytes.toString('base64') !== censusGzip) throw new Error('invalid census encoding')
  const evidence = JSON.parse(gunzipSync(bytes, { maxOutputLength: 256 * 1024 }))
  if (
    !evidence?.matched ||
    !Array.isArray(evidence.native?.rows) ||
    Object.keys(evidence).some((key) => Object.hasOwn(readings, key))
  )
    throw new Error('invalid census evidence')
  return { ...header, ...evidence }
}

module.exports = { packActiveReadings, unpackActiveReadings }
