import fs from 'fs';
import path from 'path';
import { NodeAPI as Red } from 'node-red';

export interface DebugLogEntry {
	ts: string;
	cat: string;
	[key: string]: any;
}

const MAX_LOG_BYTES = 10 * 1024 * 1024; // 10 MB per file (20 MB total with .prev)
const RING_SIZE = 500;

let logFilePath: string | null = null;
let prevLogFilePath: string | null = null;
let currentBytes = 0;
const recentRing: DebugLogEntry[] = [];

export function initDebugLog(RED?: Red): string {
	if (logFilePath) return logFilePath;
	const userDir = (RED && (RED as any).settings && (RED as any).settings.userDir) || process.cwd();
	logFilePath = path.join(userDir, 'insteon-manager-debug.jsonl');
	prevLogFilePath = path.join(userDir, 'insteon-manager-debug.prev.jsonl');
	try {
		if (fs.existsSync(logFilePath)) {
			currentBytes = fs.statSync(logFilePath).size;
		}
	} catch {
		currentBytes = 0;
	}
	return logFilePath;
}

export function getDebugLogPath(RED?: Red): string {
	return logFilePath || initDebugLog(RED);
}

export function getRecentDebugLogs(limit: number = 200): DebugLogEntry[] {
	const n = Math.max(1, Math.min(RING_SIZE, limit));
	return recentRing.slice(-n);
}

export function clearDebugLog(RED?: Red): void {
	const fp = getDebugLogPath(RED);
	recentRing.length = 0;
	currentBytes = 0;
	try { if (fs.existsSync(fp)) fs.writeFileSync(fp, ''); } catch {}
	try { if (prevLogFilePath && fs.existsSync(prevLogFilePath)) fs.unlinkSync(prevLogFilePath); } catch {}
}

function rotateIfNeeded(): void {
	if (!logFilePath || !prevLogFilePath) return;
	if (currentBytes < MAX_LOG_BYTES) return;
	try {
		if (fs.existsSync(prevLogFilePath)) fs.unlinkSync(prevLogFilePath);
		if (fs.existsSync(logFilePath)) fs.renameSync(logFilePath, prevLogFilePath);
		currentBytes = 0;
	} catch {
		currentBytes = 0;
	}
}

export function logDebug(cat: string, fields: Record<string, any> = {}): void {
	const entry: DebugLogEntry = {
		ts: new Date().toISOString(),
		cat,
		...fields
	};
	recentRing.push(entry);
	if (recentRing.length > RING_SIZE) recentRing.shift();

	if (!logFilePath) return;
	try {
		const line = JSON.stringify(entry) + '\n';
		rotateIfNeeded();
		fs.appendFile(logFilePath, line, () => {});
		currentBytes += Buffer.byteLength(line, 'utf8');
	} catch {}
}

export function toHexByte(b: any): string {
	if (typeof b !== 'number' || isNaN(b)) return '';
	return `0x${(b & 0xFF).toString(16).toUpperCase().padStart(2, '0')}`;
}

export function toHexBytes(arr?: number[] | Buffer | Uint8Array): string {
	if (!arr || !arr.length) return '';
	return Array.from(arr).map(b => (b & 0xFF).toString(16).toUpperCase().padStart(2, '0')).join(' ');
}

export function formatAddrBytes(arr?: number[]): string | undefined {
	if (!Array.isArray(arr) || arr.length !== 3) return undefined;
	return arr.map(b => (b & 0xFF).toString(16).toUpperCase().padStart(2, '0')).join('.');
}

export function decodeTxFrame(buf: Buffer | number[]): Record<string, any> {
	const bytes = Array.from(buf);
	const out: Record<string, any> = {
		hex: toHexBytes(bytes),
		len: bytes.length
	};
	if (bytes.length < 2 || bytes[0] !== 0x02) return out;
	const plmCmd = bytes[1];
	out.plmCmd = toHexByte(plmCmd);
	if (plmCmd === 0x62 && bytes.length >= 8) {
		out.op = 'SendInsteonMessage';
		out.to = formatAddrBytes(bytes.slice(2, 5));
		out.flags = toHexByte(bytes[5]);
		out.extended = (bytes[5] & 0x10) !== 0;
		out.cmd1 = toHexByte(bytes[6]);
		out.cmd2 = toHexByte(bytes[7]);
		if (out.extended && bytes.length > 8) {
			out.ext = toHexBytes(bytes.slice(8));
		}
	} else if (plmCmd === 0x61 && bytes.length >= 5) {
		out.op = 'SendAllLinkCommand';
		out.group = bytes[2];
		out.cmd1 = toHexByte(bytes[3]);
		out.cmd2 = toHexByte(bytes[4]);
	} else if (plmCmd === 0x64 && bytes.length >= 4) {
		out.op = 'StartAllLinking';
		out.mode = toHexByte(bytes[2]);
		out.group = bytes[3];
	} else if (plmCmd === 0x65) {
		out.op = 'CancelAllLinking';
	} else if (plmCmd === 0x69) {
		out.op = 'GetFirstAllLinkRecord';
	} else if (plmCmd === 0x6A) {
		out.op = 'GetNextAllLinkRecord';
	} else if (plmCmd === 0x6F && bytes.length >= 11) {
		out.op = 'ManageAllLinkRecord';
		out.ctrlCode = toHexByte(bytes[2]);
		out.flags = toHexByte(bytes[3]);
		out.group = bytes[4];
		out.device = formatAddrBytes(bytes.slice(5, 8));
		out.data = toHexBytes(bytes.slice(8, 11));
	}
	return out;
}

export function decodeRxPacket(p: any): Record<string, any> {
	if (!p || typeof p !== 'object') return {};
	const out: Record<string, any> = {
		type: toHexByte(p.type),
		typeName: p.Type
	};
	if (Array.isArray(p.from)) out.from = formatAddrBytes(p.from);
	if (Array.isArray(p.to)) out.to = formatAddrBytes(p.to);
	if (p.Flags) {
		out.subtype = p.Flags.subtype;
		out.subtypeName = p.Flags.Subtype;
		out.hops = `${p.Flags.hopsLeft}/${p.Flags.maxHops}`;
		if (p.Flags.extended) out.extended = true;
	}
	if (typeof p.cmd1 === 'number') out.cmd1 = toHexByte(p.cmd1);
	if (typeof p.cmd2 === 'number') out.cmd2 = toHexByte(p.cmd2);
	if (Array.isArray(p.extendedData) && p.extendedData.length > 0) {
		out.ext = toHexBytes(p.extendedData);
	}
	if (typeof p.ack === 'boolean') out.ack = p.ack;
	if (typeof p.linkCode === 'number') out.linkCode = p.linkCode;
	if (typeof p.allLinkGroup === 'number') out.group = p.allLinkGroup;
	if (typeof p.devcat === 'number') out.devcat = toHexByte(p.devcat);
	if (typeof p.subcat === 'number') out.subcat = toHexByte(p.subcat);
	if (typeof p.firmware === 'number') out.firmware = toHexByte(p.firmware);
	return out;
}
