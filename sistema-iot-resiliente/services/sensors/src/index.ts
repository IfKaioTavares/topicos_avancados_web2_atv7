import mqtt from 'mqtt';
import fs from 'fs';
import path from 'path';
import { spawn } from 'child_process';
import pino from 'pino';

// Config (with sensible defaults)
const SERVICE_NAME = process.env.SERVICE_NAME || 'sensors';
const DEVICE_ID = process.env.DEVICE_ID || 'sensor-001';
const LINE_ID = process.env.LINE_ID || 'line-01';
const SENSOR_TYPES = (process.env.SENSOR_TYPES || 'temperature,vibration,presence').split(',');
const PERIOD_MS = Number(process.env.PERIOD_MS || 5000);
// Force critical event every N cycles (0 disables)
const CRITICAL_INJECT_EVERY = Number(process.env.CRITICAL_INJECT_EVERY || 0);
const CRITICAL_INJECT_TYPES = (process.env.CRITICAL_INJECT_TYPES || 'temperature,vibration').split(',');

// MQTT TLS config
const MQTT_HOST = process.env.MQTT_HOST || 'broker-mqtt';
const MQTT_PORT = Number(process.env.MQTT_PORT || 8883);
const MQTT_TOPIC_BASE = process.env.MQTT_TOPIC_BASE || 'factory/lines';
const CERTS_DIR = process.env.MQTT_CERTS_DIR || '/mosquitto/certs';
const MQTT_CA = process.env.MQTT_CA || path.join(CERTS_DIR, 'ca.crt');
const MQTT_CERT = process.env.MQTT_CERT || path.join(CERTS_DIR, 'client.crt');
const MQTT_KEY = process.env.MQTT_KEY || path.join(CERTS_DIR, 'client.key');

// Critical command over CoAP+DTLS (PSK)
const COAPS_HOST = process.env.COAPS_HOST || 'actuator';
const COAPS_PORT = Number(process.env.COAPS_PORT || 5684);
const DTLS_PSK_IDENTITY = process.env.DTLS_PSK_IDENTITY || 'sensor-psk-id';
const DTLS_PSK_KEY = process.env.DTLS_PSK_KEY || 'changeme-psk';
const CRITICAL_THRESHOLD_TEMP = Number(process.env.CRIT_THRESHOLD_TEMP || 75);
const CRITICAL_THRESHOLD_VIB = Number(process.env.CRIT_THRESHOLD_VIB || 7);

const logger = pino({ name: SERVICE_NAME, level: process.env.LOG_LEVEL || 'info' });
let tickCount = 0;

function readFileSafe(p: string) {
	try {
		return fs.readFileSync(p);
	} catch (e) {
		logger.warn({ p }, 'missing file');
		return undefined;
	}
}

// Connect MQTT over TLS mutual auth
const ca = readFileSafe(MQTT_CA);
const cert = readFileSafe(MQTT_CERT);
const key = readFileSafe(MQTT_KEY);

const mqttUrl = `mqtts://${MQTT_HOST}:${MQTT_PORT}`;
const client = mqtt.connect(mqttUrl, {
	protocol: 'mqtts',
	rejectUnauthorized: false, // dev only, accept self-signed CA if not installed system-wide
	ca,
	cert,
	key,
});

client.on('connect', () => {
	logger.info({ mqttUrl }, 'connected to MQTT');
});

client.on('error', (err: Error) => {
	logger.error({ err }, 'mqtt error');
});

function randomAround(base: number, spread = 2) {
	return base + (Math.random() * spread - spread / 2);
}

type Reading = {
	timestamp: string;
	deviceId: string;
	lineId: string;
	type: string;
	value: number;
	severity: 'normal' | 'warning' | 'critical';
};

function publishTelemetry() {
    tickCount++;
    const injectNow = CRITICAL_INJECT_EVERY > 0 && (tickCount % CRITICAL_INJECT_EVERY === 0);
    // Preselect one type to inject (random among eligible), to avoid always picking the first in the list
	const eligible = SENSOR_TYPES.filter((t: string) => CRITICAL_INJECT_TYPES.includes(t) && (t === 'temperature' || t === 'vibration'));
    const injectType = injectNow && eligible.length > 0 ? eligible[Math.floor(Math.random() * eligible.length)] : null;
	for (const type of SENSOR_TYPES) {
		let value: number;
		if (type === 'temperature') value = randomAround(60, 15); // degC
		else if (type === 'vibration') value = randomAround(3, 5); // mm/s
		else if (type === 'presence') value = Math.random() > 0.8 ? 1 : 0; // binary
		else value = randomAround(10, 10);

		// Inject forced critical on schedule for the preselected type only
		if (injectType === type) {
			if (type === 'temperature') value = CRITICAL_THRESHOLD_TEMP + 5;
			else if (type === 'vibration') value = CRITICAL_THRESHOLD_VIB + 2;
			logger.warn({ type, value }, 'injecting critical reading');
		}

		const severity: Reading['severity'] =
			(type === 'temperature' && value >= CRITICAL_THRESHOLD_TEMP) ||
			(type === 'vibration' && value >= CRITICAL_THRESHOLD_VIB)
				? 'critical'
				: 'normal';

		const reading: Reading = {
			timestamp: new Date().toISOString(),
			deviceId: DEVICE_ID,
			lineId: LINE_ID,
			type,
			value,
			severity,
		};

		const topic = `${MQTT_TOPIC_BASE}/${LINE_ID}/sensors/${type}/${DEVICE_ID}`;
		client.publish(topic, JSON.stringify(reading), { qos: 1 }, (err?: Error) => {
			if (err) logger.error({ err, topic }, 'publish failed');
			else logger.debug({ topic, reading }, 'telemetry published');
		});

		if (severity === 'critical' && (type === 'temperature' || type === 'vibration')) {
			sendCriticalCommand(type, reading);
		}
	}
}

function sendCriticalCommand(type: string, reading: Reading) {
	// Use external coap-client (libcoap) with PSK for DTLS
	// coap-client -u <identity> -k <psk> -m POST coaps://host:5684/commands -e '{json}'
	const body = JSON.stringify({
		action: 'shutdown',
		reason: `${type}-critical`,
		reading,
	});
	const url = `coaps://${COAPS_HOST}:${COAPS_PORT}/commands`;
	const args = ['-u', DTLS_PSK_IDENTITY, '-k', DTLS_PSK_KEY, '-m', 'POST', url, '-e', body];
	// Prefer openssl variant if present in Debian images; fallback to generic name
	const candidates = ['coap-client-openssl', 'coap-client-gnutls', 'coap-client'];
	let proc: ReturnType<typeof spawn> | null = null;
	for (const bin of candidates) {
		try {
			proc = spawn(bin, args, { stdio: ['ignore', 'pipe', 'pipe'] });
			break;
		} catch (e) {
			// try next
		}
	}
	if (!proc) {
		logger.warn({ url }, 'no coap-client binary available');
		return;
	}
	let stdout = '';
	let stderr = '';
	proc.stdout?.on('data', (d: any) => (stdout += d.toString()));
	proc.stderr?.on('data', (d: any) => (stderr += d.toString()));
	proc.on('error', (err: Error) => {
		logger.warn({ url, err }, 'failed to spawn coap-client');
	});
	proc.on('close', (code: number) => {
		if (code === 0) logger.info({ url, stdout }, 'coap critical command sent');
		else logger.warn({ url, code, stderr }, 'coap command failed');
	});
}

logger.info({ SERVICE_NAME }, 'starting telemetry loop');
setInterval(publishTelemetry, PERIOD_MS);
publishTelemetry();

process.on('SIGINT', () => process.exit(0));
process.on('SIGTERM', () => process.exit(0));
