/// <reference types="node" />
import amqplib from 'amqplib';
import sodium from 'libsodium-wrappers-sumo';
import pino from 'pino';
import express, { Request, Response } from 'express';
import cors from 'cors';
import jwt from 'jsonwebtoken';
import { EventEmitter } from 'events';

const SERVICE_NAME = process.env.SERVICE_NAME || 'api-cloud';
const AMQP_URL = process.env.AMQP_URL || 'amqp://broker-amqp:5672';
const AMQP_EXCHANGE = process.env.AMQP_EXCHANGE || 'fog.events';
const AMQP_QUEUE = process.env.AMQP_QUEUE || 'cloud.events.q';
const AMQP_ROUTING_KEY = process.env.AMQP_ROUTING_KEY || 'region.events';
const CLOUD_PRIVATE_KEY_B64 = process.env.CLOUD_PRIVATE_KEY || '';
const HTTP_PORT = Number(process.env.HTTP_PORT || 3000);
const API_USER = process.env.API_USER || 'admin';
const API_PASS = process.env.API_PASS || 'admin123';
const JWT_SECRET = process.env.JWT_SECRET || 'dev-jwt-secret-change-me';

const logger = pino({ name: SERVICE_NAME, level: process.env.LOG_LEVEL || 'info' });

// Simple analytics/alert config
const WINDOW_MS = Number(process.env.ALERT_WINDOW_MS || 60_000); // sliding window size
const PREDICT_HORIZON_MS = Number(process.env.ALERT_PREDICT_HORIZON_MS || 30_000);
const TEMP_THRESHOLD = Number(process.env.ALERT_TEMP_THRESHOLD || 75);
const VIB_THRESHOLD = Number(process.env.ALERT_VIB_THRESHOLD || 8);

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
	logger.info({ SERVICE_NAME }, 'api-cloud starting');
	await sodium.ready;
	if (!CLOUD_PRIVATE_KEY_B64) throw new Error('CLOUD_PRIVATE_KEY not set');
	const skBuf = Buffer.from(CLOUD_PRIVATE_KEY_B64, 'base64');
	const seed = new Uint8Array(skBuf);
	const kp = sodium.crypto_box_seed_keypair(seed);
	const pk = kp.publicKey;
	const sk = kp.privateKey;
	logger.info({ CLOUD_PUBLIC_KEY: Buffer.from(pk).toString('base64') }, 'derived public key');

	// Event store + stream
	const events: Array<{ meta: any; data: any; ts: number }> = [];
	const maxEvents = 500;
	const bus = new EventEmitter();

	// Alert store
	const alerts: Array<{ meta: any; data: any; ts: number }> = [];
	const maxAlerts = 200;

	// Sliding windows per device/type
	type Sample = { ts: number; value: number };
	const windows: Map<string, Sample[]> = new Map();

	function keyOf(deviceId: string, type: string) {
		return `${deviceId}::${type}`;
	}

	function updateWindow(deviceId: string, type: string, sample: Sample) {
		const k = keyOf(deviceId, type);
		const arr = windows.get(k) || [];
		arr.push(sample);
		const cutoff = Date.now() - WINDOW_MS;
		while (arr.length && arr[0].ts < cutoff) arr.shift();
		windows.set(k, arr);
		return arr;
	}

	function statsAndSlope(samples: Sample[]) {
		if (samples.length === 0) return { n: 0, mean: 0, std: 0, slope: 0 };
		const n = samples.length;
		const mean = samples.reduce((a, s) => a + s.value, 0) / n;
		const variance = samples.reduce((a, s) => a + (s.value - mean) ** 2, 0) / n;
		const std = Math.sqrt(variance);
		// simple linear regression on (t,value)
		const t0 = samples[0].ts;
		let sumX = 0,
			sumY = 0,
			sumXY = 0,
			sumXX = 0;
		samples.forEach((s) => {
			const x = (s.ts - t0) / 1000; // seconds
			const y = s.value;
			sumX += x;
			sumY += y;
			sumXY += x * y;
			sumXX += x * x;
		});
		const denom = n * sumXX - sumX * sumX;
		const slope = denom !== 0 ? (n * sumXY - sumX * sumY) / denom : 0; // units per second
		return { n, mean, std, slope };
	}

	function maybeAlert(meta: any, payload: any) {
		// payload: { kind, msg: { timestamp, deviceId, lineId, type, value, severity } }
		const kind: string = payload?.kind;
		const msg = payload?.msg || {};
		const type: string = msg.type;
		const value: number = Number(msg.value);
		const deviceId: string = msg.deviceId;
		if (!deviceId || typeof value !== 'number') return;
		if (type !== 'temperature' && type !== 'vibration') return; // basic rules for now

		const samples = updateWindow(deviceId, type, { ts: Date.now(), value });
		const { n, mean, std, slope } = statsAndSlope(samples);

		const threshold = type === 'temperature' ? TEMP_THRESHOLD : VIB_THRESHOLD;
		// predict time to threshold from last value and slope
		const last = samples[samples.length - 1];
		let timeToCrossMs: number | null = null;
		if (slope > 0) {
			const seconds = (threshold - last.value) / slope; // seconds until crossing
			if (seconds >= 0 && isFinite(seconds)) timeToCrossMs = seconds * 1000;
		}

		const shouldWarn = (last.value >= threshold) || (timeToCrossMs !== null && timeToCrossMs <= PREDICT_HORIZON_MS) || (type === 'vibration' && std > 3.0);
		if (!shouldWarn) return;

		const rule = type === 'temperature' ? 'temp_predicted_overheat' : 'vib_risk';
		const level = last.value >= threshold ? 'critical' : 'warning';
		const alertEvt = {
			meta: { ...meta, topic: 'ai/alerts', severity: level },
			data: {
				kind: 'ai-alert',
				rule,
				level,
				score: { timeToCrossMs, std, slope, mean, n },
				at: new Date().toISOString(),
				src: { deviceId, lineId: msg.lineId, type },
				last: { value: last.value, timestamp: msg.timestamp },
			},
			ts: Date.now(),
		};
		alerts.push(alertEvt);
		if (alerts.length > maxAlerts) alerts.splice(0, alerts.length - maxAlerts);
		bus.emit('evt', alertEvt);
		logger.warn({ alert: alertEvt.data, meta: alertEvt.meta }, 'AI alert');
	}

	// HTTP server
	const app = express();
	app.use(cors());
	app.use(express.json());

	app.get('/health', (_req: Request, res: Response) => {
		res.json({ ok: true, service: SERVICE_NAME, exchange: AMQP_EXCHANGE, queue: AMQP_QUEUE, events: events.length, publicKey: Buffer.from(pk).toString('base64') });
	});

	app.post('/auth/login', (req: Request, res: Response) => {
		const { username, email, password } = req.body || {};
		const user = username || email;
		if (user === API_USER && password === API_PASS) {
			const token = jwt.sign({ sub: user }, JWT_SECRET, { expiresIn: '1h' });
			return res.json({ token });
		}
		return res.status(401).json({ error: 'invalid_credentials' });
	});

	function authMiddleware(req: any, res: any, next: any) {
		const hdr = req.headers['authorization'] || '';
		const m = /^Bearer (.+)$/.exec(hdr);
		if (!m) return res.status(401).json({ error: 'missing_token' });
		try {
			jwt.verify(m[1], JWT_SECRET);
			return next();
		} catch {
			return res.status(401).json({ error: 'invalid_token' });
		}
	}

	app.get('/api/events', authMiddleware, (req: Request, res: Response) => {
		const limit = Math.max(1, Math.min(1000, Number(req.query.limit || 100)));
		res.json(events.slice(-limit));
	});

	app.get('/api/alerts', authMiddleware, (req: Request, res: Response) => {
		const limit = Math.max(1, Math.min(1000, Number(req.query.limit || 100)));
		res.json(alerts.slice(-limit));
	});

	app.get('/api/stream', authMiddleware, (req: Request, res: Response) => {
		res.setHeader('Content-Type', 'text/event-stream');
		res.setHeader('Cache-Control', 'no-cache');
		res.flushHeaders?.();
		const onEvt = (evt: any) => {
			res.write(`data: ${JSON.stringify(evt)}\n\n`);
		};
		bus.on('evt', onEvt);
		req.on('close', () => bus.off('evt', onEvt));
	});

	app.listen(HTTP_PORT, () => logger.info({ HTTP_PORT }, 'http server listening'));

	const conn = await connectAmqpWithRetry(AMQP_URL, logger);
	const ch = await conn.createChannel();
	await ch.assertExchange(AMQP_EXCHANGE, 'fanout', { durable: true });
	await ch.assertQueue(AMQP_QUEUE, { durable: true });
	await ch.bindQueue(AMQP_QUEUE, AMQP_EXCHANGE, AMQP_ROUTING_KEY);
	logger.info({ AMQP_QUEUE, AMQP_EXCHANGE, AMQP_ROUTING_KEY }, 'AMQP bound');

		await ch.consume(AMQP_QUEUE, (msg: amqplib.ConsumeMessage | null) => {
		if (!msg) return;
		try {
			const body = JSON.parse(msg.content.toString());
				const sealedB64 = body.payload as string;
				const cipher = new Uint8Array(Buffer.from(sealedB64, 'base64'));
				const plain = sodium.crypto_box_seal_open(cipher, pk, sk);
			const decoded = JSON.parse(Buffer.from(plain).toString('utf8'));
			const evt = { meta: body.meta, data: decoded, ts: Date.now() };
			// store
			events.push(evt);
			if (events.length > maxEvents) events.splice(0, events.length - maxEvents);
			// stream
			bus.emit('evt', evt);
			logger.info({ meta: evt.meta, data: evt.data }, 'decrypted event');
			// run analytics/alerts on sensor data
			maybeAlert(evt.meta, evt.data);
			ch.ack(msg);
		} catch (e: any) {
			logger.error({ err: e?.message, stack: e?.stack }, 'failed to decrypt/process');
			ch.nack(msg, false, false);
		}
	});
}

main().catch((e) => {
	logger.error({ err: e?.message, stack: (e as any)?.stack }, 'api-cloud failed to start');
	process.exit(1);
});

process.on('SIGINT', () => process.exit(0));
process.on('SIGTERM', () => process.exit(0));
