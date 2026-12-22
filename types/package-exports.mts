import * as named from '@countly/kafkajs'
import * as alias from 'kafkajs'

const kafka = new named.Kafka({ brokers: [], enableMetricsPush: true })
const producer = kafka.producer({ telemetryMaxBytes: 1 })
const id: Promise<string> = producer.clientInstanceId()
const sameType: typeof named.KafkaJSTelemetryError = alias.KafkaJSTelemetryError
const error: named.KafkaJSTelemetryError = new sameType('x', { reason: 'limit' })
// @ts-expect-error the share consumer is not released
kafka.shareConsumer({ groupId: 'package-exports' })
// @ts-expect-error private metrics have no exported package path
import { privateMetric } from '@countly/kafkajs/src/telemetry/metrics'
void [id, error, privateMetric]
