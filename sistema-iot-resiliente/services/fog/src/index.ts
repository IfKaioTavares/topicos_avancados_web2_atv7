import mqtt from 'mqtt';
import amqplib from 'amqplib';
import fs from 'fs';
import path from 'path';
import pino from 'pino';
import sodium from 'libsodium-wrappers-sumo';

const SERVICE_NAME = process.env.SERVICE_NAME || 'fog';
const REGION_ID = process.env.REGION_ID || 'region-01';

// MQTT TLS
const MQTT_HOST = process.env.MQTT_HOST || 'broker-mqtt';
const MQTT_PORT = Number(process.env.MQTT_PORT || 8883);
const MQTT_TOPIC = process.env.MQTT_SUB_TOPIC || 'factory/#';
const CERTS_DIR = process.env.MQTT_CERTS_DIR || '/mosquitto/certs';
const MQTT_CA = process.env.MQTT_CA || path.join(CERTS_DIR, 'ca.crt');
const MQTT_CERT = process.env.MQTT_CERT || path.join(CERTS_DIR, 'client.crt');
const MQTT_KEY = process.env.MQTT_KEY || path.join(CERTS_DIR, 'client.key');

// RabbitMQ
const AMQP_URL = process.env.AMQP_URL || 'amqp://broker-amqp:5672';
const AMQP_EXCHANGE = process.env.AMQP_EXCHANGE || 'fog.events';
const AMQP_ROUTING_KEY = process.env.AMQP_ROUTING_KEY || 'region.events';

// E2EE
const CLOUD_PUBLIC_KEY_B64 = process.env.CLOUD_PUBLIC_KEY || '';

const logger = pino({ name: SERVICE_NAME, level: process.env.LOG_LEVEL || 'info' });

function readFileSafe(p: string) {
	try { return fs.readFileSync(p); } catch { return undefined; }
}

async function connectAmqpWithRetry(url: string, logger: pino.Logger) {
	let delay = 2000;
	const max = 30000;
	for (;;) {
		try {
			logger.info({ AMQP_URL: url }, 'connecting AMQP');
			const conn = await amqplib.connect(url);
			return conn;
		} catch (err: any) {
			logger.warn({ err: err?.message }, `AMQP connect failed, retrying in ${delay}ms`);
			await new Promise((r) => setTimeout(r, delay));
			delay = Math.min(max, delay * 2);
		}
	}
}

async function main() {
	logger.info({ SERVICE_NAME, REGION_ID }, 'fog starting');
	await sodium.ready;
	logger.info('libsodium ready');
	const ca = readFileSafe(MQTT_CA);
	const cert = readFileSafe(MQTT_CERT);
	const key = readFileSafe(MQTT_KEY);
	const mqttUrl = `mqtts://${MQTT_HOST}:${MQTT_PORT}`;
	const mclient = mqtt.connect(mqttUrl, { protocol: 'mqtts', rejectUnauthorized: false, ca, cert, key });
	logger.info({ mqttUrl, hasCert: !!cert, hasKey: !!key }, 'mqtt connecting');

	// Prepare AMQP connection concurrently to avoid missing MQTT connect event
	const chReady = (async () => {
		const amqp = await connectAmqpWithRetry(AMQP_URL, logger);
		const ch = await amqp.createChannel();
		await ch.assertExchange(AMQP_EXCHANGE, 'fanout', { durable: true });
		logger.info({ AMQP_EXCHANGE }, 'AMQP ready');
		return ch;
	})();

	mclient.on('connect', () => {
		logger.info({ mqttUrl }, 'fog connected to MQTT');
		mclient.subscribe(MQTT_TOPIC, { qos: 1 }, (err: Error | null) => {
			if (err) logger.error({ err }, 'subscribe error');
			else logger.info({ topic: MQTT_TOPIC }, 'subscribed');
		});
	});

	mclient.on('error', (err: Error) => {
		logger.error({ err: err?.message }, 'mqtt connection error');
	});

	mclient.on('close', () => {
		logger.warn('mqtt connection closed');
	});

	mclient.on('message', async (topic: string, payload: Buffer) => {
		try {
			const msg = JSON.parse(payload.toString());
			const aggregated = aggregate(msg, topic);
			if (!aggregated) return;
			const ch = await chReady;
			const sealed = seal(aggregated);
			const out = Buffer.from(sealed).toString('base64');
			const meta = { regionId: REGION_ID, ts: Date.now(), topic, severity: msg?.severity };
			const content = Buffer.from(JSON.stringify({ meta, payload: out }));
			ch.publish(AMQP_EXCHANGE, AMQP_ROUTING_KEY, content, { contentType: 'application/json', persistent: true });
			logger.info({ topic, meta }, 'published sealed event to AMQP');
		} catch (e) {
			logger.warn({ e }, 'message processing failed');
		}
	});
}

function aggregate(msg: any, topic: string) {
	// Forward all telemetry from sensors (normal + critical) and actuator states
	if (msg?.type && msg?.deviceId) {
		const kind = msg.severity === 'critical' ? 'sensor-critical' : 'sensor-telemetry';
		return { kind, msg };
	}
	if (msg?.status) return { kind: 'actuator-state', msg };
	return null;
}

function seal(data: any) {
	if (!CLOUD_PUBLIC_KEY_B64) throw new Error('CLOUD_PUBLIC_KEY not set');
	const pub = Buffer.from(CLOUD_PUBLIC_KEY_B64, 'base64');
	return sodium.crypto_box_seal(Buffer.from(JSON.stringify(data)), pub);
}

main().catch((e: any) => {
	logger.error({ err: String(e?.message || e), stack: e?.stack }, 'fog failed to start');
	process.exit(1);
});

process.on('SIGINT', () => process.exit(0));
process.on('SIGTERM', () => process.exit(0));
