import mqtt from 'mqtt';
import pino from 'pino';
import fs from 'fs';
import path from 'path';
import { spawn } from 'child_process';

const SERVICE_NAME = process.env.SERVICE_NAME || 'actuator';
const ACTUATOR_ID = process.env.ACTUATOR_ID || 'act-001';
const LINE_ID = process.env.LINE_ID || 'line-01';
const MQTT_HOST = process.env.MQTT_HOST || 'broker-mqtt';
const MQTT_PORT = Number(process.env.MQTT_PORT || 8883);
const MQTT_TOPIC_STATE = process.env.MQTT_TOPIC_STATE || `factory/actuators/${ACTUATOR_ID}/state`;
const CERTS_DIR = process.env.MQTT_CERTS_DIR || '/mosquitto/certs';
const MQTT_CA = process.env.MQTT_CA || path.join(CERTS_DIR, 'ca.crt');
const MQTT_CERT = process.env.MQTT_CERT || path.join(CERTS_DIR, 'client.crt');
const MQTT_KEY = process.env.MQTT_KEY || path.join(CERTS_DIR, 'client.key');

// CoAP DTLS PSK config
const COAPS_PORT = Number(process.env.COAPS_PORT || 5684);
const DTLS_PSK_IDENTITY = process.env.DTLS_PSK_IDENTITY || 'sensor-psk-id';
const DTLS_PSK_KEY = process.env.DTLS_PSK_KEY || 'changeme-psk';

const logger = pino({ name: SERVICE_NAME, level: process.env.LOG_LEVEL || 'info' });

function readFileSafe(p: string) {
	try { return fs.readFileSync(p); } catch { return undefined; }
}

// MQTT connect (TLS)
const ca = readFileSafe(MQTT_CA);
const cert = readFileSafe(MQTT_CERT);
const key = readFileSafe(MQTT_KEY);
const mqttUrl = `mqtts://${MQTT_HOST}:${MQTT_PORT}`;
const client = mqtt.connect(mqttUrl, { protocol: 'mqtts', rejectUnauthorized: false, ca, cert, key });
client.on('connect', () => logger.info({ mqttUrl }, 'connected to MQTT'));
client.on('error', (err) => logger.error({ err }, 'mqtt error'));

// Publish initial state
function publishState(state: any) {
	client.publish(MQTT_TOPIC_STATE, JSON.stringify({
		timestamp: new Date().toISOString(),
		actuatorId: ACTUATOR_ID,
		lineId: LINE_ID,
		...state,
	}), { qos: 1 });
}

publishState({ status: 'ready' });

// Start CoAP DTLS server using libcoap (coap-server)
// We’ll run a tiny server that expects POST to /commands with JSON body.
// coap-server supports PSK with options: -k <psk> -u <identity> -p <port>
const coapArgs = ['-k', DTLS_PSK_KEY, '-u', DTLS_PSK_IDENTITY, '-p', String(COAPS_PORT)];
const coap = spawn('coap-server-openssl', coapArgs, { stdio: ['ignore', 'pipe', 'pipe'] });
let coapOut = '';
let coapErr = '';
coap.stdout.on('data', (d) => (coapOut += d.toString()));
coap.stderr.on('data', (d) => (coapErr += d.toString()));
coap.on('spawn', () => logger.info({ COAPS_PORT }, 'coap-server started (DTLS PSK)'));
coap.on('close', (code) => logger.warn({ code, coapOut, coapErr }, 'coap-server exited'));

// coap-server default handlers are generic; we’ll parse its stdout for incoming payloads.
// In a real impl you'd embed a Node CoAP DTLS server, but stable DTLS libs are scarce.

// Very naive parsing: if coapOut contains a JSON, treat as command.
setInterval(() => {
	if (!coapOut) return;
	const buf = coapOut;
	coapOut = '';
	const match = buf.match(/[\{\[].*[\}\]]/s);
	if (match) {
		try {
			const cmd = JSON.parse(match[0]);
			logger.info({ cmd }, 'received critical command');
			// Example action
			if (cmd.action === 'shutdown') {
				publishState({ status: 'shutdown', reason: cmd.reason || 'critical' });
			} else {
				publishState({ status: 'ack', action: cmd.action || 'unknown' });
			}
		} catch (e) {
			logger.warn({ e }, 'failed to parse CoAP payload');
		}
	}
}, 1000);

['SIGINT','SIGTERM'].forEach(sig => process.on(sig as any, () => process.exit(0)));
// Minimal Stage 1 bootstrap: keep process alive and log readiness
const serviceName = process.env.SERVICE_NAME || 'actuator';
console.log(`[${serviceName}] starting (Stage 1 placeholder)`);

// Simple heartbeat to stdout so container logs show liveness
setInterval(() => {
	process.stdout.write(`.${serviceName}.`);
}, 10000);

// Handle shutdown gracefully
['SIGINT', 'SIGTERM'].forEach((sig) => {
	process.on(sig as NodeJS.Signals, () => {
		console.log(`\n[${serviceName}] received ${sig}, exiting`);
		process.exit(0);
	});
});

console.log(`[${serviceName}] ready`);
