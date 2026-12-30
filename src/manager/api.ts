import fs from 'fs';
import path from 'path';
import { EventEmitter } from 'events';
import express, { Request, Response } from 'express';
import { NodeAPI as Red } from 'node-red';
import PLM, { AllLinkRecordOperation, AllLinkRecordType, Byte, InsteonDevice, Packet, PacketID, Utilities } from '../plm/main';
import { getDeviceCapabilities } from '../plm/capabilities';
import { initDebugLog, getDebugLogPath, getRecentDebugLogs, clearDebugLog, logDebug, decodeTxFrame, decodeRxPacket } from './debugLog';
import { InsteonModemConfigNode } from '../types/types';
import { InsteonManagerStore, SceneMember } from './store';

let storeInstance: InsteonManagerStore | null = null;
let activeModemNode: InsteonModemConfigNode | null = null;
const modemLifecycle = new EventEmitter();
modemLifecycle.setMaxListeners(200);
const sceneLifecycle = new EventEmitter();
sceneLifecycle.setMaxListeners(200);
const recentSceneEvents = new Map<string, number>();

export interface SceneStateEvent {
	group: number;
	sceneName: string;
	areaName?: string;
	room?: string;
	topic: 'on' | 'off' | 'dim';
	status: 'on' | 'off';
	level: number;
	fast?: boolean;
	source: 'physical' | 'remote';
	triggerAddress?: string;
	triggerButton?: number;
	timestamp: string;
}

export function onSceneStateChange(listener: (ev: SceneStateEvent) => void): () => void {
	sceneLifecycle.on('scene-state', listener);
	return () => {
		sceneLifecycle.removeListener('scene-state', listener);
	};
}

function emitSceneStateEvent(ev: SceneStateEvent): void {
	if (ev.source === 'physical') {
		const dedupeKey = `${ev.group}:${ev.status}:${ev.level}:${ev.triggerAddress || ''}:${ev.triggerButton || 1}`;
		const nowMs = Date.now();
		const prevMs = recentSceneEvents.get(dedupeKey) || 0;
		if (nowMs - prevMs < 1500) return;
		recentSceneEvents.set(dedupeKey, nowMs);
		if (recentSceneEvents.size > 100) {
			for (const [k, ts] of recentSceneEvents.entries()) {
				if (nowMs - ts > 5000) recentSceneEvents.delete(k);
			}
		}
	}
	sceneLifecycle.emit('scene-state', ev);
}
let routesRegistered = false;
const sseClients = new Set<Response>();

// High-level FIFO PLM job queue so multi-step hardware operations never interleave on the modem
let plmQueueChain: Promise<void> = Promise.resolve();
let plmCurrentJob: string | null = null;
const plmPendingJobs: string[] = [];

function getPlmQueueStatus() {
	return {
		active: plmCurrentJob !== null,
		current: plmCurrentJob,
		pending: plmPendingJobs.length
	};
}

function broadcastQueueStatus(): void {
	broadcastEvent('queue-status', getPlmQueueStatus());
}

export function runPlmJob<T>(label: string, fn: () => Promise<T>): Promise<T> {
	plmPendingJobs.push(label);
	broadcastQueueStatus();

	const run = async (): Promise<T> => {
		const idx = plmPendingJobs.indexOf(label);
		if (idx !== -1) plmPendingJobs.splice(idx, 1);
		plmCurrentJob = label;
		broadcastQueueStatus();
		const t0 = Date.now();
		logDebug('queue.start', { label, pending: plmPendingJobs.length });
		try {
			const result = await fn();
			logDebug('queue.done', { label, ms: Date.now() - t0 });
			return result;
		} catch (err: any) {
			logDebug('queue.err', { label, ms: Date.now() - t0, error: err?.message || String(err) });
			throw err;
		} finally {
			plmCurrentJob = null;
			broadcastQueueStatus();
		}
	};

	const resultPromise = plmQueueChain.then(run, run);
	plmQueueChain = resultPromise.then(() => undefined, () => undefined);
	return resultPromise;
}
const LINKING_SESSION_TIMEOUT_MS = 10 * 60 * 1000; // 10 minutes
const PLM_LINKING_KEEPALIVE_MS = 3 * 60 * 1000;    // Refresh PLM's 4-min hardware linking timer every 3 min
const PLM_LINKING_REARM_DELAY_MS = 500;            // Brief settle delay after 0x53 before re-arming 0x64

let linkingState: {
	active: boolean;
	mode: number;
	group: number;
	startedAt: string | null;
	expiresAt: string | null;
	linkedDevices: string[];
} = {
	active: false,
	mode: 0x03,
	group: 1,
	startedAt: null,
	expiresAt: null,
	linkedDevices: []
};
let linkingTimeout: ReturnType<typeof setTimeout> | null = null;
let linkingKeepalive: ReturnType<typeof setInterval> | null = null;
let linkingRearmTimeout: ReturnType<typeof setTimeout> | null = null;

function clearLinkingTimers(): void {
	if (linkingTimeout) { clearTimeout(linkingTimeout); linkingTimeout = null; }
	if (linkingKeepalive) { clearInterval(linkingKeepalive); linkingKeepalive = null; }
	if (linkingRearmTimeout) { clearTimeout(linkingRearmTimeout); linkingRearmTimeout = null; }
}

function resetLinkingSessionTimeout(RED: Red): void {
	if (linkingTimeout) { clearTimeout(linkingTimeout); linkingTimeout = null; }
	linkingState.expiresAt = new Date(Date.now() + LINKING_SESSION_TIMEOUT_MS).toISOString();
	linkingTimeout = setTimeout(() => {
		stopLinkingSession(RED, { sendCancel: true, reason: 'timeout' }).catch(() => {});
	}, LINKING_SESSION_TIMEOUT_MS);
}

function resetLinkingKeepalive(): void {
	if (linkingKeepalive) { clearInterval(linkingKeepalive); linkingKeepalive = null; }
	linkingKeepalive = setInterval(() => {
		if (!linkingState.active || !activeModemNode?.plm?.connected) return;
		runPlmJob('Refreshing PLM linking mode...', async () => {
			if (!linkingState.active || !activeModemNode?.plm?.connected) return;
			await activeModemNode.plm.cancelLinking().catch(() => {});
			if (!linkingState.active || !activeModemNode?.plm?.connected) return;
			await activeModemNode.plm.startLinking(linkingState.mode as any, linkingState.group as Byte);
		}).catch(() => {});
	}, PLM_LINKING_KEEPALIVE_MS);
}

async function stopLinkingSession(
	RED: Red,
	options: { sendCancel?: boolean; reason?: 'manual' | 'timeout' | 'disconnected' } = {}
): Promise<string[]> {
	const addressesToSync = [...linkingState.linkedDevices];
	const wasActive = linkingState.active;
	clearLinkingTimers();
	linkingState = {
		active: false,
		mode: 0x03,
		group: 1,
		startedAt: null,
		expiresAt: null,
		linkedDevices: []
	};

	if (wasActive || options.reason === 'manual') {
		broadcastEvent('linking-status', {
			...linkingState,
			reason: options.reason || 'manual',
			syncedCount: addressesToSync.length
		});
	}

	if (options.sendCancel !== false && activeModemNode?.plm?.connected) {
		try {
			await runPlmJob('Exiting PLM linking mode...', async () => {
				if (activeModemNode?.plm?.connected) {
					// PLM may return NAK if it already exited linking mode on its own; never abort post-linking sync
					await activeModemNode.plm.cancelLinking().catch(() => {});
					await new Promise(r => setTimeout(r, 500));
				}
			});
		} catch {}
	}

	if (addressesToSync.length > 0 && activeModemNode?.plm?.connected) {
		runPlmJob('Syncing PLM links after linking...', async () => {
			const plm = getActivePlm();
			const plmAddr = Utilities.toAddressString(plm.info.id);
			const store = getManagerStore(RED);
			await plm.syncLinks();
			if (activeModemNode) syncPlmSnapshotToStore(RED, activeModemNode);
			// Ensure every newly linked device also has the reverse reporting link (Device Controller G1 -> PLM Responder G1)
			for (const addr of addressesToSync) {
				try {
					const addrBytes = Utilities.toAddressArray(addr) as Byte[];
					const devMeta = store.getState().devices[addr];
					const cCat = devMeta?.cat ? (parseInt(devMeta.cat, 16) as Byte) : (0x01 as Byte);
					const cSub = devMeta?.subcat ? (parseInt(devMeta.subcat, 16) as Byte) : (0x00 as Byte);
					const cFw = devMeta?.firmware ? (parseInt(devMeta.firmware, 16) as Byte) : (0x00 as Byte);
					await plm.manageAllLinkRecord(
						addrBytes,
						0x01 as Byte,
						AllLinkRecordOperation.ModifyFirstResponderFoundOrAdd,
						AllLinkRecordType.Responder,
						[cCat, cSub, cFw]
					);
					await writeDeviceLink(plm, addr, plmAddr, 1, true, 100, 31, 1);
				} catch {}
			}
			await plm.syncLinks();
			if (activeModemNode) syncPlmSnapshotToStore(RED, activeModemNode);
			await new Promise(r => setTimeout(r, 500));
		}).catch(() => {});
		for (const addr of addressesToSync) {
			runPlmJob(`Syncing EEPROM for ${addr}...`, async () => {
				try {
					await syncDeviceEepromUnlocked(RED, addr);
				} catch {
					// Brief retry in case the device was still settling after linking
					await new Promise(r => setTimeout(r, 1000));
					await syncDeviceEepromUnlocked(RED, addr).catch(() => {});
				}
			}).catch(() => {});
		}
	}

	return addressesToSync;
}

export function getManagerStore(RED: Red): InsteonManagerStore {
	if (!storeInstance) {
		const userDir = (RED.settings as any)?.userDir || '/data';
		storeInstance = new InsteonManagerStore(userDir);
	}
	return storeInstance;
}

export function getActiveModemNode(): InsteonModemConfigNode | null {
	return activeModemNode;
}

export function onActiveModemChange(listener: (node: InsteonModemConfigNode | null) => void): () => void {
	modemLifecycle.on('changed', listener);
	return () => {
		modemLifecycle.removeListener('changed', listener);
	};
}

let attachedTxPlm: PLM | null = null;
const onPlmTx = (buf: Buffer) => {
	logDebug('plm.tx', decodeTxFrame(buf));
};

export function setActiveModemNode(RED: Red, node: InsteonModemConfigNode | null): void {
	initDebugLog(RED);
	if (attachedTxPlm && attachedTxPlm !== node?.plm) {
		attachedTxPlm.removeListener('tx', onPlmTx);
		attachedTxPlm = null;
	}
	activeModemNode = node;
	const store = getManagerStore(RED);
	modemLifecycle.emit('changed', node);
	if (node && node.plm) {
		if (attachedTxPlm !== node.plm) {
			node.plm.on('tx', onPlmTx);
			attachedTxPlm = node.plm;
		}
		logDebug('plm.state', {
			connected: !!node.plm.connected,
			address: node.plm.info?.id ? Utilities.toAddressString(node.plm.info.id) : node.address,
			path: node.path
		});
		broadcastEvent('plm-status', {
			connected: !!node.plm.connected,
			address: node.plm.info?.id ? Utilities.toAddressString(node.plm.info.id) : node.address
		});
	} else {
		logDebug('plm.state', { connected: false });
		if (linkingState.active) {
			stopLinkingSession(RED, { sendCancel: false, reason: 'disconnected' }).catch(() => {});
		}
		broadcastEvent('plm-status', { connected: false });
	}
	// Sync initial PLM snapshot if ready
	if (node?.plm?.connected && node.plm.links) {
		syncPlmSnapshotToStore(RED, node);
	}
}

export function syncPlmSnapshotToStore(RED: Red, node: InsteonModemConfigNode): void {
	if (!node?.plm) return;
	const store = getManagerStore(RED);
	const plmAddr = node.plm.info?.id && node.plm.info.id.some((b: number) => b !== 0)
		? Utilities.toAddressString(node.plm.info.id)
		: node.address;
	const links = (node.plm.links || []).map((l: any) => ({
		group: l.group,
		device: Utilities.toAddressString(l.device),
		type: l.type
	}));

	store.updatePlmSnapshot({
		nodeId: node.id,
		path: node.path,
		address: plmAddr,
		firmware: node.plm.info?.firmware !== undefined ? `0x${node.plm.info.firmware.toString(16).toUpperCase()}` : undefined,
		links
	});

	broadcastEvent('state-updated', { reason: 'plm-synced' });
}

// Cache [cat, subcat, fw] from SetButtonPressed (0x01/0x02) broadcasts so 0x53 linking completions
// that report 0x00/0x00/0x00 (common for battery sensors linking as Controller) still identify the device.
const recentDeviceInfoByAddr = new Map<string, { cat: number; subcat: number; firmware: number; seenAt: number }>();

export function notifyIncomingPacket(RED: Red, packet: Packet.Packet): void {
	const p: any = packet;
	if (p && p.type !== PacketID.AllLinkRecordResponse) {
		logDebug('plm.rx', decodeRxPacket(p));
	}

	/* Capture cat/subcat/firmware from Standard Broadcast SetButtonPressed (0x01/0x02, subtype 4) */
	if (
		p &&
		p.type === PacketID.StandardMessageReceived &&
		p.Flags?.subtype === 4 &&
		(p.cmd1 === 0x01 || p.cmd1 === 0x02) &&
		Array.isArray(p.from) && p.from.length === 3 &&
		Array.isArray(p.to) && p.to.length === 3 &&
		(p.to[0] !== 0 || p.to[1] !== 0)
	) {
		const bAddr = Utilities.toAddressString(p.from);
		recentDeviceInfoByAddr.set(bAddr, {
			cat: p.to[0],
			subcat: p.to[1],
			firmware: p.to[2] ?? 0,
			seenAt: Date.now()
		});
	}

	/* Handle manual Set-Button ALL-Linking Completed (0x53) ONLY when manual linking mode is active
	 * (programmatic Adopt / Add-by-ID handles its own linkDevice + sync flow without racing). */
	if (linkingState.active && p && p.type === PacketID.AllLinkingCompleted && Array.isArray(p.from) && p.from.length === 3) {
		const addr = Utilities.toAddressString(p.from);
		const store = getManagerStore(RED);
		const hasPacketInfo = p.devcat != null && p.subcat != null && (p.devcat !== 0 || p.subcat !== 0);
		const cachedBroadcast = recentDeviceInfoByAddr.get(addr);
		const effCat = hasPacketInfo ? p.devcat : cachedBroadcast?.cat;
		const effSubcat = hasPacketInfo ? p.subcat : cachedBroadcast?.subcat;
		const effFw = hasPacketInfo ? (p.firmware ?? 0) : cachedBroadcast?.firmware;

		const full: any = (effCat != null && effSubcat != null)
			? PLM.getFullDeviceInfo(effCat, effSubcat, effFw ?? 0)
			: undefined;
		const catHex = effCat != null ? `0x${effCat.toString(16).toUpperCase().padStart(2, '0')}` : undefined;
		const subcatHex = effSubcat != null ? `0x${effSubcat.toString(16).toUpperCase().padStart(2, '0')}` : undefined;
		const fwHex = effFw != null ? `0x${effFw.toString(16).toUpperCase().padStart(2, '0')}` : undefined;

		const device = store.upsertDevice(addr, {
			online: true,
			unlinked: false,
			lastSeen: new Date().toISOString(),
			...(full ? {
				model: full.name,
				description: full.description,
				deviceClass: full.class
			} : {}),
			...(catHex ? { cat: catHex } : {}),
			...(subcatHex ? { subcat: subcatHex } : {}),
			...(fwHex ? { firmware: fwHex } : {})
		});

		if (!linkingState.linkedDevices.includes(addr)) {
			linkingState.linkedDevices.push(addr);
		}
		// Reset the 10-minute inactivity timer every time a new device is linked
		resetLinkingSessionTimeout(RED);
		broadcastEvent('linking-status', linkingState);
		broadcastEvent('linking-completed', { device, group: p.allLinkGroup, linkCode: p.linkCode, continuous: true });

		/* PLM hardware automatically exits ALL-Linking mode after each 0x53 completion.
		 * Re-arm it immediately so the user can keep walking around pressing Set buttons.
		 * Full PLM/EEPROM sync runs once linking mode is exited or times out. */
		if (linkingRearmTimeout) clearTimeout(linkingRearmTimeout);
		linkingRearmTimeout = setTimeout(() => {
			linkingRearmTimeout = null;
			if (!linkingState.active || !activeModemNode?.plm?.connected) return;
			runPlmJob('Re-arming PLM linking mode...', async () => {
				if (!linkingState.active || !activeModemNode?.plm?.connected) return;
				await activeModemNode.plm.startLinking(linkingState.mode as any, linkingState.group as Byte);
				if (linkingState.active) resetLinkingKeepalive();
			}).catch(() => {});
		}, PLM_LINKING_REARM_DELAY_MS);
		return;
	}

	/* Only mark a device online from actual RF/powerline messages received FROM the device (0x50/0x51),
	 * NOT from local PLM EEPROM packets like AllLinkRecordResponse (0x57). */
	const isRemoteTraffic = p && (
		p.type === PacketID.StandardMessageReceived ||
		p.type === PacketID.ExtendedMessageReceived
	);
	if (isRemoteTraffic && Array.isArray(p.from) && p.from.length === 3) {
		const addr = Utilities.toAddressString(p.from);
		const store = getManagerStore(RED);
		/* Only update state for devices already tracked in Insteon Manager —
		 * do not auto-create entries for overheard traffic from other hubs or unlinked switches. */
		if (store.getState().devices[addr]) {
			const patch: any = {
				online: true,
				lastSeen: new Date().toISOString()
			};
			if (p.Flags?.subtype === 5 && p.cmd2 === 0xFF) {
				patch.unlinked = true;
			}
			// Populate model/cat/subcat from SetButtonPressed (0x01/0x02) broadcast when a tracked device wakes up
			const devEntry = store.getState().devices[addr];
			let wokeUnsyncedDevice = false;
			if (
				p.Flags?.subtype === 4 &&
				(p.cmd1 === 0x01 || p.cmd1 === 0x02) &&
				Array.isArray(p.to) && p.to.length === 3 &&
				(p.to[0] !== 0 || p.to[1] !== 0)
			) {
				const fullInfo: any = PLM.getFullDeviceInfo(p.to[0], p.to[1], p.to[2] ?? 0);
				patch.cat = `0x${p.to[0].toString(16).toUpperCase().padStart(2, '0')}`;
				patch.subcat = `0x${p.to[1].toString(16).toUpperCase().padStart(2, '0')}`;
				patch.firmware = `0x${(p.to[2] ?? 0).toString(16).toUpperCase().padStart(2, '0')}`;
				if (fullInfo) {
					patch.model = fullInfo.name;
					patch.description = fullInfo.description;
					patch.deviceClass = fullInfo.class;
				}
				if (!devEntry?.lastSynced) wokeUnsyncedDevice = true;
			}
			// Update live state from direct ACKs (cmd2 = exact level 0..255) and physical broadcasts (0x11-0x14)
			const devCaps = getDeviceCapabilities(patch.cat || devEntry?.cat, patch.subcat || devEntry?.subcat, patch.description || devEntry?.description || devEntry?.model);
			const nowIso = new Date().toISOString();
			const isSwitchCmd = p.cmd1 === 0x11 || p.cmd1 === 0x12 || p.cmd1 === 0x13 || p.cmd1 === 0x14;
			const isOffCmd = p.cmd1 === 0x13 || p.cmd1 === 0x14;
			const isFastCmd = p.cmd1 === 0x12 || p.cmd1 === 0x14;
			if (devCaps.controls.dualOutlet && isSwitchCmd) {
				// Only physical Group Broadcasts (subtype 6) and ALL-Link Cleanups (subtype 2) carry the outlet group (1=top, 2=bottom).
				// Direct ACKs (subtype 1) do not include D1=0x02, and our command endpoint already updates outletState accurately.
				if (p.Flags?.subtype === 6 || p.Flags?.subtype === 2) {
					const btnGroup = p.Flags?.subtype === 6
						? (Array.isArray(p.to) && typeof p.to[2] === 'number' ? p.to[2] : 1)
						: (typeof p.cmd2 === 'number' && p.cmd2 > 0 ? p.cmd2 : 1);
					const prevOut = devEntry?.outletState || { top: false, bottom: false };
					const nextOut = {
						top: btnGroup === 1 ? !isOffCmd : prevOut.top,
						bottom: btnGroup === 2 ? !isOffCmd : prevOut.bottom
					};
					patch.outletState = nextOut;
					patch.level = (nextOut.top || nextOut.bottom) ? 100 : 0;
					patch.stateUpdatedAt = nowIso;
				}
			} else if (p.cmd1 === 0x11 || p.cmd1 === 0x12) {
				const isDirectAck = p.Flags?.subtype === 1; // ACKofDirectMessage
				if (isDirectAck && typeof p.cmd2 === 'number') {
					patch.level = Math.round((p.cmd2 / 255) * 100);
				} else {
					const cachedOn = devEntry?.extendedConfig?.onLevel;
					patch.level = typeof cachedOn === 'number' ? Math.round((cachedOn / 255) * 100) : 100;
				}
				patch.stateUpdatedAt = nowIso;
			} else if (isOffCmd) {
				patch.level = 0;
				patch.stateUpdatedAt = nowIso;
			}
			// Battery sensor heartbeat (Group 4 broadcast: 0x11 = healthy, 0x13 = low battery)
			// and Motion Sensor Group 3 Low Battery broadcast (0x11 = low battery)
			if (p.Flags?.subtype === 6 && Array.isArray(p.to) && p.to[2] === 0x04 && (p.cmd1 === 0x11 || p.cmd1 === 0x13)) {
				patch.lastHeartbeat = nowIso;
				patch.batteryLow = (p.cmd1 === 0x13);
			} else if (p.Flags?.subtype === 6 && Array.isArray(p.to) && p.to[2] === 0x03 && p.cmd1 === 0x11 && devCaps.profile === 'motion-sensor') {
				patch.batteryLow = true;
			}
			const updated = store.upsertDevice(addr, patch);
			broadcastEvent('device-updated', updated);

			// Auto-flush queued settings writes when a sleeping battery sensor wakes up and transmits
			if (Array.isArray(devEntry?.pendingWrites) && devEntry.pendingWrites.length > 0 && activeModemNode?.plm?.connected) {
				flushPendingWritesForDevice(RED, addr).catch(() => {});
			}
			// Auto-sync an unsynced device (e.g. battery sensor) right when the user wakes it via its Set button
			if (wokeUnsyncedDevice && !linkingState.active && activeModemNode?.plm?.connected) {
				syncDeviceEeprom(RED, addr).catch(() => {});
			}
			// Opportunistic once-per-24h battery voltage / ambient light refresh when a Motion Sensor transmits
			if (
				devCaps.profile === 'motion-sensor' &&
				p.Flags?.subtype === 6 &&
				Array.isArray(p.to) && (p.to[2] === 0x01 || p.to[2] === 0x02) &&
				!linkingState.active &&
				activeModemNode?.plm?.connected
			) {
				tryOpportunisticMotionBatteryRead(RED, addr);
			}

			// Propagate physical group broadcasts (subtype 6) / ALL-Link cleanups (subtype 2) to controlled scenes & 3-way peers
			const isPhysicalGroup = p.Flags?.subtype === 6 || p.Flags?.subtype === 2;
			const isManualDimEnd = p.cmd1 === 0x18 || p.cmd1 === 0x15 || p.cmd1 === 0x16;
			if (isManualDimEnd && isPhysicalGroup) {
				const btnGroup = p.Flags?.subtype === 6
					? (Array.isArray(p.to) && typeof p.to[2] === 'number' ? p.to[2] : 1)
					: (typeof p.cmd2 === 'number' && p.cmd2 > 0 ? p.cmd2 : 1);
				scheduleManualDimStatusPoll(RED, addr, btnGroup);
			}
			if (isSwitchCmd && isPhysicalGroup) {
				const btnGroup = p.Flags?.subtype === 6
					? (Array.isArray(p.to) && typeof p.to[2] === 'number' ? p.to[2] : 1)
					: (typeof p.cmd2 === 'number' && p.cmd2 > 0 ? p.cmd2 : 1);
				const st = store.getState();
				const updatedPeers = new Set<string>([addr]);
				let sceneUpdated = false;

				for (const sc of Object.values(st.scenes || {})) {
					const members = sc.members || [];
					const isCtrl = members.some(m =>
						m.address.toUpperCase() === addr &&
						(m.role === 'controller' || m.role === 'both') &&
						(m.button || 1) === btnGroup
					);
					if (!isCtrl) continue;

					const sceneLevel = isOffCmd ? 0 : (typeof patch.level === 'number' ? patch.level : 100);
					store.upsertScene(sc.group, sc.name, undefined, { level: sceneLevel, stateUpdatedAt: nowIso });
					sceneUpdated = true;
					emitSceneStateEvent({
						group: sc.group,
						sceneName: sc.name || `Scene ${sc.group}`,
						areaName: sc.areaName || (sc as any).floorName || '',
						room: sc.room || '',
						topic: isOffCmd ? 'off' : 'on',
						status: isOffCmd ? 'off' : 'on',
						level: sceneLevel,
						fast: isFastCmd,
						source: 'physical',
						triggerAddress: addr,
						triggerButton: btnGroup,
						timestamp: nowIso
					});

					for (const m of members) {
						const peerAddr = m.address.toUpperCase();
						if (updatedPeers.has(peerAddr) || !st.devices[peerAddr]) continue;
						if (m.role !== 'responder' && m.role !== 'both') continue;
						const peerLevel = isOffCmd ? 0 : (isFastCmd ? 100 : (typeof m.onLevel === 'number' ? m.onLevel : 100));
						const peerUpd = store.upsertDevice(peerAddr, { level: peerLevel, stateUpdatedAt: nowIso });
						broadcastEvent('device-updated', peerUpd);
						updatedPeers.add(peerAddr);
					}
				}

				// Also propagate to any direct peer device with an active Responder link to (addr, btnGroup)
				for (const [peerAddr, peerDev] of Object.entries(st.devices || {})) {
					if (updatedPeers.has(peerAddr)) continue;
					const matchLink = (peerDev.links || []).find((l: any) =>
						l.Type?.active &&
						!l.Type?.control &&
						(l.deviceAddress || '').toUpperCase() === addr &&
						Number(l.group) === btnGroup
					);
					if (!matchLink) continue;
					const linkLvl = typeof matchLink.onLevel === 'number' ? Math.round((matchLink.onLevel / 255) * 100) : 100;
					const peerLevel = isOffCmd ? 0 : (isFastCmd ? 100 : linkLvl);
					const peerUpd = store.upsertDevice(peerAddr, { level: peerLevel, stateUpdatedAt: nowIso });
					broadcastEvent('device-updated', peerUpd);
					updatedPeers.add(peerAddr);
				}

				if (sceneUpdated) {
					broadcastEvent('state-updated', { reason: 'physical-scene-update', from: addr, group: btnGroup });
				}
			}
		}
		broadcastEvent('packet', {
			from: addr,
			cmd1: p.cmd1,
			cmd2: p.cmd2,
			type: p.Type || p.type,
			timestamp: new Date().toISOString()
		});
	}
}

function enrichDevice(dev: any): any {
	if (!dev) return dev;
	const baseCaps = getDeviceCapabilities(dev.cat, dev.subcat, dev.description || dev.model);
	const rawDimmable = !!baseCaps.controls.dimmable;
	const capabilities = dev.forceOnOff
		? {
			...baseCaps,
			controls: {
				...baseCaps.controls,
				rawDimmable,
				dimmable: false
			},
			operatingFlags: baseCaps.operatingFlags.filter(f => f !== 'resumeDim'),
			extendedProperties: baseCaps.extendedProperties.filter(p => p !== 'rampRate' && p !== 'onLevel')
		}
		: {
			...baseCaps,
			controls: {
				...baseCaps.controls,
				rawDimmable
			}
		};
	return {
		...dev,
		capabilities
	};
}

const manualDimPollTimers = new Map<string, NodeJS.Timeout>();

function scheduleManualDimStatusPoll(RED: any, address: string, btnGroup?: number): void {
	const addr = address.toUpperCase();
	const prev = manualDimPollTimers.get(addr);
	if (prev) clearTimeout(prev);

	const timer = setTimeout(() => {
		manualDimPollTimers.delete(addr);
		if (!activeModemNode?.plm?.connected) return;
		const store = getManagerStore(RED);
		if (!store.getState().devices[addr]) return;

		runPlmJob(`Querying level for ${addr}...`, async () => {
			const plm = getActivePlm();
			const addrBytes = Utilities.toAddressArray(addr) as Byte[];
			const pkt: any = await InsteonDevice.statusRequest(plm, addrBytes, 0x00);
			if (!pkt || typeof pkt.cmd2 !== 'number') return;

			const lvl = Math.round((pkt.cmd2 / 255) * 100);
			const nowIso = new Date().toISOString();
			const updated = store.upsertDevice(addr, {
				online: true,
				level: lvl,
				stateUpdatedAt: nowIso,
				lastSeen: nowIso
			});
			broadcastEvent('device-updated', updated);

			if (typeof btnGroup === 'number') {
				const st = store.getState();
				const updatedPeers = new Set<string>([addr]);
				let sceneUpdated = false;

				for (const sc of Object.values(st.scenes || {})) {
					const members = sc.members || [];
					const isCtrl = members.some(m =>
						m.address.toUpperCase() === addr &&
						(m.role === 'controller' || m.role === 'both') &&
						(m.button || 1) === btnGroup
					);
					if (!isCtrl) continue;

					store.upsertScene(sc.group, sc.name, undefined, { level: lvl, stateUpdatedAt: nowIso });
					sceneUpdated = true;
					emitSceneStateEvent({
						group: sc.group,
						sceneName: sc.name || `Scene ${sc.group}`,
						areaName: sc.areaName || (sc as any).floorName || '',
						room: sc.room || '',
						topic: lvl > 0 ? 'on' : 'off',
						status: lvl > 0 ? 'on' : 'off',
						level: lvl,
						fast: false,
						source: 'physical',
						triggerAddress: addr,
						triggerButton: btnGroup,
						timestamp: nowIso
					});

					for (const m of members) {
						const peerAddr = m.address.toUpperCase();
						if (updatedPeers.has(peerAddr) || !st.devices[peerAddr]) continue;
						if (m.role !== 'responder' && m.role !== 'both') continue;
						const peerDev = st.devices[peerAddr];
						const peerCaps = getDeviceCapabilities(peerDev.cat, peerDev.subcat, peerDev.description || peerDev.model);
						const peerDimmable = !!peerCaps.controls.dimmable && !peerDev.forceOnOff;
						const peerLevel = peerDimmable ? lvl : (lvl > 0 ? 100 : 0);
						const peerUpd = store.upsertDevice(peerAddr, { level: peerLevel, stateUpdatedAt: nowIso });
						broadcastEvent('device-updated', peerUpd);
						updatedPeers.add(peerAddr);
					}
				}

				for (const [peerAddr, peerDev] of Object.entries(st.devices || {})) {
					if (updatedPeers.has(peerAddr)) continue;
					const matchLink = (peerDev.links || []).find((l: any) =>
						l.Type?.active &&
						!l.Type?.control &&
						(l.deviceAddress || '').toUpperCase() === addr &&
						Number(l.group) === btnGroup
					);
					if (!matchLink) continue;
					const peerCaps = getDeviceCapabilities(peerDev.cat, peerDev.subcat, peerDev.description || peerDev.model);
					const peerDimmable = !!peerCaps.controls.dimmable && !peerDev.forceOnOff;
					const peerLevel = peerDimmable ? lvl : (lvl > 0 ? 100 : 0);
					const peerUpd = store.upsertDevice(peerAddr, { level: peerLevel, stateUpdatedAt: nowIso });
					broadcastEvent('device-updated', peerUpd);
					updatedPeers.add(peerAddr);
				}

				if (sceneUpdated) {
					broadcastEvent('state-updated', { reason: 'physical-scene-update', from: addr, group: btnGroup });
				}
			}
		}).catch(() => {});
	}, 400);

	manualDimPollTimers.set(addr, timer);
}

let floorplanProviderRegistered = false;

function ensureFloorplanProvider(RED?: Red): void {
	const fp = (globalThis as any).__nodeRedFloorplan;
	if (!fp || typeof fp.registerProvider !== 'function') return;
	if (floorplanProviderRegistered) return;
	const store = storeInstance || (RED ? getManagerStore(RED) : null);
	if (!store) return;

	floorplanProviderRegistered = true;
	fp.registerProvider({
		id: 'insteon',
		name: 'Insteon Manager',
		inspectorTarget: 'insteon-manager',
		listEntities: () => {
			const st = store.getState();
			const areasById = new Map((st.areas || []).map(a => [a.id, a.name]));
			return Object.values(st.devices || {}).map(rawDev => {
				const d = enrichDevice(rawDev);
				const ctrl = d.capabilities?.controls || {};
				const kind = d.role === 'remote'
					? 'remote'
					: (ctrl.dimmable ? 'dimmer' : (ctrl.onOff ? 'switch' : 'sensor'));
				return {
					id: d.address,
					label: d.name || d.address,
					areaName: (d.areaName || (d.areaId ? areasById.get(d.areaId) : '') || '').trim() || undefined,
					room: (d.room || '').trim() || undefined,
					kind,
					online: d.online ?? null,
					unlinked: !!d.unlinked,
					level: typeof d.level === 'number' ? d.level : null,
					active: typeof d.level === 'number' && d.level > 0,
					badge: d.role === 'remote' ? 'R' : undefined,
					badgeColor: d.role === 'remote' ? 'purple' : undefined,
					subtitle: d.model || d.description || undefined,
					inspectorUrl: `/insteon-manager/#/devices?device=${encodeURIComponent(d.address)}`,
					inspectorTarget: 'insteon-manager'
				};
			});
		},
		onAction: async (entityId: string, action: { type: string; level?: number }) => {
			const address = String(entityId || '').toUpperCase();
			const prev = store.getState().devices[address];
			if (!prev) return;
			let cmd1: Byte = 0x11;
			let cmd2: Byte = 0xFF;
			let newLevel = 100;
			if (action.type === 'off') {
				cmd1 = 0x13; cmd2 = 0x00; newLevel = 0;
			} else if (action.type === 'on') {
				cmd1 = 0x11; cmd2 = 0xFF; newLevel = 100;
			} else if (action.type === 'toggle') {
				const currentlyOn = typeof prev.level === 'number' && prev.level > 0;
				cmd1 = currentlyOn ? 0x13 : 0x11;
				cmd2 = currentlyOn ? 0x00 : 0xFF;
				newLevel = currentlyOn ? 0 : 100;
			} else if (action.type === 'level' && typeof action.level === 'number') {
				const pct = Math.max(0, Math.min(100, Math.round(action.level)));
				cmd1 = pct === 0 ? 0x13 : 0x11;
				cmd2 = Math.round((pct / 100) * 255) as Byte;
				newLevel = pct;
			} else {
				return;
			}

			const updated = await runPlmJob(`Floorplan ${action.type} -> ${address}...`, async () => {
				const plm = getActivePlm();
				const addrBytes = Utilities.toAddressArray(address) as Byte[];
				await plm.sendStandardCommand(addrBytes, cmd1, cmd2);
				return store.upsertDevice(address, {
					online: true,
					level: newLevel,
					lastSeen: new Date().toISOString(),
					stateUpdatedAt: new Date().toISOString()
				});
			});
			broadcastEvent('device-updated', updated);
		}
	});
}

const lastMotionBattProbeAt = new Map<string, number>();
const MOTION_BATT_PROBE_INTERVAL_MS = 24 * 60 * 60 * 1000;

function tryOpportunisticMotionBatteryRead(RED: Red, address: string): void {
	const addr = address.toUpperCase();
	const now = Date.now();
	const prevProbe = lastMotionBattProbeAt.get(addr) || 0;
	if (now - prevProbe < MOTION_BATT_PROBE_INTERVAL_MS) return;

	const store = getManagerStore(RED);
	const dev = store.getState().devices[addr];
	if (!dev) return;
	const prevReadMs = dev.batteryUpdatedAt ? Date.parse(dev.batteryUpdatedAt) : (dev.lastSynced ? Date.parse(dev.lastSynced) : 0);
	if (prevReadMs && (now - prevReadMs) < MOTION_BATT_PROBE_INTERVAL_MS) {
		lastMotionBattProbeAt.set(addr, prevReadMs);
		return;
	}

	lastMotionBattProbeAt.set(addr, now);
	runPlmJob(`Reading battery voltage for ${addr}...`, async () => {
		if (!activeModemNode?.plm?.connected || linkingState.active) return;
		const plm = getActivePlm();
		const addrBytes = Utilities.toAddressArray(addr) as Byte[];
		const c = dev.cat ? (parseInt(dev.cat, 16) as Byte) : (0x10 as Byte);
		const s = dev.subcat ? (parseInt(dev.subcat, 16) as Byte) : (0x01 as Byte);
		const DeviceClass: any = (await Utilities.getDeviceClass(c, s)) || InsteonDevice;
		const inst: any = new DeviceClass(addrBytes, plm, { debug: false, syncInfo: false, syncLinks: false } as any);
		const ext = await inst.readExtendedConfig();
		if (ext && typeof ext.batteryLevel === 'number' && ext.batteryLevel > 0) {
			const nowIso = new Date().toISOString();
			const updated = store.upsertDevice(addr, {
				extendedConfig: ext,
				batteryLow: ext.batteryLevel <= 72,
				batteryUpdatedAt: nowIso,
				lastSeen: nowIso
			});
			broadcastEvent('device-updated', updated);
		}
	}).catch(() => {
		// Silent best-effort: sensor may already have returned to sleep
	});
}

export interface QueryAllSummary {
	total: number;
	online: number;
	offline: number;
	skippedBattery: number;
	skippedHubs: number;
	offlineDevices: Array<{ address: string; name: string; error: string }>;
	results: Array<{ address: string; name: string; online: boolean; level?: number; outletState?: { top: boolean; bottom: boolean }; error?: string }>;
	aborted?: boolean;
}

export async function querySingleDeviceStatus(RED: Red, rawAddress: string): Promise<{
	level: number;
	outletState?: { top: boolean; bottom: boolean };
	sensorState?: boolean;
	updated: any;
}> {
	const address = rawAddress.toUpperCase();
	const store = getManagerStore(RED);
	try {
		const res = await runPlmJob(`Querying status for ${address}...`, async () => {
			const plm = getActivePlm();
			const addrBytes = Utilities.toAddressArray(address) as Byte[];
			const existingDev = store.getState().devices[address];
			const caps = getDeviceCapabilities(existingDev?.cat, existingDev?.subcat, existingDev?.description || existingDev?.model);

			let lvl = 0;
			let outState: { top: boolean; bottom: boolean } | undefined = undefined;
			let sensState: boolean | undefined = undefined;

			if (caps.controls.dualOutlet) {
				// On 2663-222 Dual-Band Outlet, 0x19 0x01 returns the bitmask for both outlets (bit 0 = top, bit 1 = bottom).
				// Do NOT send 0x19 0x00 first, as its 0xFF duplicate ACK can collide with the 0x19 0x01 response.
				const outPkt: any = await InsteonDevice.statusRequest(plm, addrBytes, 0x01);
				const mask = Number(outPkt?.cmd2 ?? 0);
				outState = { top: (mask & 0x01) !== 0, bottom: (mask & 0x02) !== 0 };
				lvl = (outState.top || outState.bottom) ? 100 : 0;
			} else {
				const pkt: any = await InsteonDevice.statusRequest(plm, addrBytes, 0x00);
				const rawByte = typeof pkt?.cmd2 === 'number' ? pkt.cmd2 : 0;
				lvl = Math.round((rawByte / 255) * 100);
				if (caps.controls.sensorInput) {
					try {
						const sensPkt: any = await InsteonDevice.statusRequest(plm, addrBytes, 0x01);
						sensState = Number(sensPkt?.cmd2 ?? 0) > 0;
					} catch {}
				}
			}

			const nowIso = new Date().toISOString();
			const dev = store.upsertDevice(address, {
				online: true,
				unlinked: false,
				level: lvl,
				...(outState ? { outletState: outState } : {}),
				...(sensState !== undefined ? { sensorState: sensState } : {}),
				stateUpdatedAt: nowIso,
				lastSeen: nowIso
			});
			return { level: lvl, outletState: outState, sensorState: sensState, updated: dev };
		});
		broadcastEvent('device-updated', res.updated);
		return res;
	} catch (err: any) {
		const existingDev = store.getState().devices[address];
		const caps = getDeviceCapabilities(existingDev?.cat, existingDev?.subcat, existingDev?.description || existingDev?.model);
		const msg = err?.message || 'Status query timed out';
		const isUnlinked = /not linked to this plm/i.test(msg);
		// Never mark sleeping battery sensors offline on a status poll timeout
		if (existingDev && !caps.controls.batteryPowered) {
			const updated = store.upsertDevice(address, isUnlinked ? { online: true, unlinked: true } : { online: false });
			broadcastEvent('device-updated', updated);
		}
		throw err;
	}
}

export async function queryAllWiredDevices(RED: Red): Promise<QueryAllSummary> {
	const store = getManagerStore(RED);
	const allDevices = Object.values(store.getState().devices || {});
	const targets: any[] = [];
	let skippedBattery = 0;
	let skippedHubs = 0;

	for (const dev of allDevices) {
		const caps = getDeviceCapabilities(dev.cat, dev.subcat, dev.description || dev.model);
		if (caps.controls.batteryPowered) {
			skippedBattery++;
			continue;
		}
		if (dev.cat === '0x03' || /powerlinc|modem|hub/i.test(dev.description || dev.model || '')) {
			skippedHubs++;
			continue;
		}
		targets.push(dev);
	}

	const results: QueryAllSummary['results'] = [];
	const offlineDevices: QueryAllSummary['offlineDevices'] = [];
	let online = 0;
	let offline = 0;
	let aborted = false;

	for (const dev of targets) {
		if (linkingState.active || !activeModemNode?.plm?.connected) {
			aborted = true;
			break;
		}
		const addr = dev.address.toUpperCase();
		const name = dev.name || addr;
		try {
			const r = await querySingleDeviceStatus(RED, addr);
			online++;
			results.push({ address: addr, name, online: true, level: r.level, ...(r.outletState ? { outletState: r.outletState } : {}) });
		} catch (err: any) {
			offline++;
			const errMsg = err?.message || 'No response';
			offlineDevices.push({ address: addr, name, error: errMsg });
			results.push({ address: addr, name, online: false, error: errMsg });
		}
		await new Promise(r => setTimeout(r, 250));
	}

	return {
		total: targets.length,
		online,
		offline,
		skippedBattery,
		skippedHubs,
		offlineDevices,
		results,
		...(aborted ? { aborted: true } : {})
	};
}

function broadcastEvent(event: string, data: any): void {
	const out = event === 'device-updated' ? enrichDevice(data) : data;
	const payload = `event: ${event}\ndata: ${JSON.stringify(out)}\n\n`;
	for (const res of sseClients) {
		try {
			res.write(payload);
		} catch {
			sseClients.delete(res);
		}
	}
	ensureFloorplanProvider();
	const fp = (globalThis as any).__nodeRedFloorplan;
	if (fp && floorplanProviderRegistered) {
		if (event === 'device-updated' && out?.address) {
			fp.emitState('insteon', out.address, {
				label: out.name || out.address,
				online: out.online ?? null,
				unlinked: !!out.unlinked,
				level: typeof out.level === 'number' ? out.level : null,
				active: typeof out.level === 'number' && out.level > 0,
				room: (out.room || '').trim() || undefined
			});
		} else if (event === 'device-deleted') {
			fp.notifyEntitiesChanged('insteon');
		}
	}
}

function getActivePlm(): PLM {
	if (!activeModemNode || !activeModemNode.plm || !activeModemNode.plm.connected) {
		throw new Error('PLM is not connected');
	}
	return activeModemNode.plm;
}

async function syncDeviceEepromUnlocked(RED: Red, address: string) {
	const addr = address.toUpperCase();
	const store = getManagerStore(RED);
	broadcastEvent('device-sync-status', { address: addr, syncing: true });
	try {
		const plm = getActivePlm();
		const addrBytes = Utilities.toAddressArray(addr) as Byte[];

		const existingDev = store.getState().devices[addr];
		let raw: { cat: Byte; subcat: Byte; firmware: Byte };
		let identified = true;
		try {
			raw = await plm.queryDeviceInfo(addrBytes, 5000);
		} catch (infoErr: any) {
			// Battery sensors (e.g. 2842-222) in flashing-LED mode often ACK 0x10 without sending a follow-up broadcast.
			// If we already know cat/subcat OR the device ACKed 0x10 (proving it is awake), proceed to config & ALDB sync.
			const cachedCat = existingDev?.cat ? parseInt(existingDev.cat, 16) : 0;
			const cachedSubcat = existingDev?.subcat ? parseInt(existingDev.subcat, 16) : 0;
			const cachedFw = existingDev?.firmware ? parseInt(existingDev.firmware, 16) : 0;
			if (cachedCat > 0 || cachedSubcat > 0) {
				raw = { cat: cachedCat as Byte, subcat: cachedSubcat as Byte, firmware: cachedFw as Byte };
			} else if (infoErr?.deviceAcked) {
				identified = false;
				raw = { cat: 0x00 as Byte, subcat: 0x00 as Byte, firmware: 0x00 as Byte };
			} else {
				throw infoErr;
			}
		}
		const full: any = identified ? PLM.getFullDeviceInfo(raw.cat, raw.subcat, raw.firmware) : undefined;
		const catHex = `0x${raw.cat.toString(16).toUpperCase().padStart(2, '0')}`;
		const subcatHex = `0x${raw.subcat.toString(16).toUpperCase().padStart(2, '0')}`;
		const fwHex = `0x${raw.firmware.toString(16).toUpperCase().padStart(2, '0')}`;

		const DeviceClass: any = (await Utilities.getDeviceClass(raw.cat, raw.subcat)) || InsteonDevice;
		const device: any = new DeviceClass(addrBytes, plm, { debug: false, syncInfo: false, syncLinks: false } as any);
		let config: any = undefined;
		let extendedConfig: any = undefined;
		let links: any[] | undefined = undefined;
		let level: number | undefined = undefined;
		let outletState: { top: boolean; bottom: boolean } | undefined = undefined;
		const syncCaps = getDeviceCapabilities(catHex, subcatHex, full?.description || full?.name);

		try {
			if (syncCaps.controls.dualOutlet) {
				const outPkt: any = await InsteonDevice.statusRequest(plm, addrBytes, 0x01);
				if (outPkt && typeof outPkt.cmd2 === 'number') {
					const mask = Number(outPkt.cmd2);
					outletState = { top: (mask & 0x01) !== 0, bottom: (mask & 0x02) !== 0 };
					level = (outletState.top || outletState.bottom) ? 100 : 0;
				}
			} else {
				const statusPkt: any = await InsteonDevice.statusRequest(plm, addrBytes, 0x00);
				if (statusPkt && typeof statusPkt.cmd2 === 'number') {
					level = Math.round((statusPkt.cmd2 / 255) * 100);
				}
			}
		} catch {}
		try { config = await device?.readConfig(); } catch {}
		try { extendedConfig = await device?.readExtendedConfig(); } catch {}
		try {
			const rawLinks = await retryPlmOp(`Reading links from ${addr}`, async () => (await device?.syncLinks()) ?? []);
			links = rawLinks.map((l: any) => ({
				...l,
				deviceAddress: Array.isArray(l.device) ? Utilities.toAddressString(l.device) : l.device
			}));

			// Ensure every non-PLM device has its Controller (device) -> Responder (PLM) reporting links:
			// - Group 1 for all devices
			// - Groups 2 (Dusk/Dawn) & 3 (Low Battery) for Motion Sensors
			// - Groups 2 (Wet) & 4 (Heartbeat) for Leak Sensors
			// - Group 4 (Heartbeat) for Open/Close & Hidden Door Sensors
			// - Group 2 (Bottom Outlet) for Dual-Band Outlets
			if (raw.cat !== 0x03 && plm.info?.id) {
				const plmAddr = Utilities.toAddressString(plm.info.id).toUpperCase();
				const requiredGroups: number[] = [1];
				if (syncCaps.controls.dualOutlet) {
					requiredGroups.push(2);
				} else if (syncCaps.profile === 'motion-sensor') {
					requiredGroups.push(2, 3);
				} else if (syncCaps.controls.batteryPowered) {
					const isLeak = raw.subcat === 0x08 || /leak/i.test(full?.description || full?.name || '');
					if (isLeak) requiredGroups.push(2, 4);
					else requiredGroups.push(4);
				}

				const plmLinks = store.getState().plm?.links || [];
				let anyAdded = false;
				for (const grp of requiredGroups) {
					const hasDevCtrl = (links || []).some((l: any) =>
						l.Type?.active &&
						Boolean(l.Type?.control) &&
						String(l.deviceAddress || '').toUpperCase() === plmAddr &&
						Number(l.group) === grp
					);
					const hasPlmResp = plmLinks.some((l: any) =>
						String(l.device || '').toUpperCase() === addr &&
						Number(l.group) === grp &&
						!l.control
					);
					if (!hasDevCtrl || !hasPlmResp) {
						try {
							if (!hasPlmResp) {
								await plm.manageAllLinkRecord(
									addrBytes,
									grp as Byte,
									AllLinkRecordOperation.ModifyFirstResponderFoundOrAdd,
									AllLinkRecordType.Responder,
									[raw.cat as Byte, raw.subcat as Byte, raw.firmware as Byte]
								);
							}
							if (!hasDevCtrl) {
								await writeDeviceLink(plm, addr, plmAddr, grp, true, 100, 0, grp);
							}
							anyAdded = true;
						} catch {}
					}
				}
				if (anyAdded) {
					try {
						const refreshed = await retryPlmOp(`Reading links from ${addr}`, async () => (await device?.syncLinks()) ?? []);
						links = refreshed.map((l: any) => ({
							...l,
							deviceAddress: Array.isArray(l.device) ? Utilities.toAddressString(l.device) : l.device
						}));
						await plm.syncLinks();
						if (activeModemNode) syncPlmSnapshotToStore(RED, activeModemNode);
					} catch {}
				}
			}
		} catch {}

		const motionBattRaw = (syncCaps.profile === 'motion-sensor' && typeof extendedConfig?.batteryLevel === 'number' && extendedConfig.batteryLevel > 0)
			? extendedConfig.batteryLevel
			: undefined;

		const updated = store.upsertDevice(addr, {
			online: true,
			unlinked: false,
			lastSeen: new Date().toISOString(),
			lastSynced: new Date().toISOString(),
			...(level !== undefined ? { level, stateUpdatedAt: new Date().toISOString() } : {}),
			...(outletState ? { outletState } : {}),
			...(motionBattRaw !== undefined ? { batteryLow: motionBattRaw <= 72, batteryUpdatedAt: new Date().toISOString() } : {}),
			model: full?.name || 'Unknown Device',
			description: full?.description || `Cat ${catHex} / Subcat ${subcatHex}`,
			cat: catHex,
			subcat: subcatHex,
			firmware: fwHex,
			deviceClass: full?.class || 'InsteonDevice',
			config,
			extendedConfig,
			...(links !== undefined ? { links } : {})
		});

		broadcastEvent('device-updated', updated);
		return updated;
	} finally {
		broadcastEvent('device-sync-status', { address: addr, syncing: false });
	}
}

async function syncDeviceEeprom(RED: Red, address: string) {
	const addr = address.toUpperCase();
	return runPlmJob(`Syncing EEPROM for ${addr}...`, () => syncDeviceEepromUnlocked(RED, addr));
}

export interface SceneCommandOptions {
	status?: 'on' | 'off';
	level?: number;
	fast?: boolean;
	allowDiscreteBrightnessOverride?: boolean;
}

export interface SceneCommandResult {
	mode: 'all-link' | 'discrete';
	status: 'on' | 'off';
	level?: number;
	dimmed?: string[];
	skippedNonDimmable?: string[];
	failed?: Array<{ address: string; error: string }>;
}

export async function executeSceneCommand(
	RED: Red,
	plm: PLM,
	group: number,
	opts: SceneCommandOptions = {}
): Promise<SceneCommandResult> {
	const store = getManagerStore(RED);
	const state = store.getState();
	const sc = state.scenes[String(group)];
	const hasLevel = typeof opts.level === 'number' && Number.isFinite(opts.level);

	const sceneHasForceOnOff = (() => {
		const addrs = new Set<string>();
		if (sc?.members && sc.members.length > 0) sc.members.forEach(m => addrs.add(m.address.toUpperCase()));
		else (state.plm?.links || []).filter(l => l.group === group).forEach(l => addrs.add(l.device.toUpperCase()));
		for (const a of addrs) {
			if (state.devices[a]?.forceOnOff) return true;
		}
		return false;
	})();
	const effectiveFast = !!(opts.fast || sceneHasForceOnOff);

	if (hasLevel) {
		const enabled = (opts.allowDiscreteBrightnessOverride !== false) && (sc?.allowDiscreteBrightness !== false);
		if (!enabled) {
			const err: any = new Error('Discrete brightness is disabled for this scene');
			err.statusCode = 400;
			throw err;
		}

		const pct = Math.round(Math.max(0, Math.min(100, opts.level!)));
		if (pct === 0) {
			await runPlmJob(`Sending Scene ${group} OFF...`, async () => {
				const cmd1: Byte = effectiveFast ? 0x14 : 0x13;
				await plm.sendAllLinkCommand(group as Byte, cmd1, 0x00);
			});
			const now = new Date().toISOString();
			if (sc) {
				store.upsertScene(group, sc.name, undefined, { level: 0, stateUpdatedAt: now });
			}
			const memberAddrs = new Set<string>();
			if (sc?.members && sc.members.length > 0) {
				sc.members.forEach(m => memberAddrs.add(m.address.toUpperCase()));
			} else {
				(state.plm?.links || []).filter(l => l.group === group).forEach(l => memberAddrs.add(l.device.toUpperCase()));
			}
			for (const addr of memberAddrs) {
				if (state.devices[addr]) {
					const updated = store.upsertDevice(addr, { level: 0, stateUpdatedAt: now });
					broadcastEvent('device-updated', updated);
				}
			}
			broadcastEvent('state-updated', { reason: 'scene-command', group, level: 0 });
			emitSceneStateEvent({
				group,
				sceneName: sc?.name || `Scene ${group}`,
				areaName: sc?.areaName || (sc as any)?.floorName || '',
				room: sc?.room || '',
				topic: 'off',
				status: 'off',
				level: 0,
				fast: !!opts.fast,
				source: 'remote',
				timestamp: now
			});
			return { mode: 'all-link', status: 'off', level: 0 };
		}

		const memberAddrs = new Set<string>();
		if (sc?.members && sc.members.length > 0) {
			sc.members.forEach(m => memberAddrs.add(m.address.toUpperCase()));
		} else {
			(state.plm?.links || []).filter(l => l.group === group).forEach(l => memberAddrs.add(l.device.toUpperCase()));
			if (memberAddrs.size === 0 && Array.isArray((plm as any).links)) {
				for (const l of (plm as any).links) {
					if (l.group === group && l.device) {
						memberAddrs.add(Utilities.toAddressString(l.device).toUpperCase());
					}
				}
			}
		}

		const dimmableAddrs: string[] = [];
		const skippedNonDimmable: string[] = [];
		for (const addr of memberAddrs) {
			const dev = state.devices[addr];
			const caps = getDeviceCapabilities(dev?.cat, dev?.subcat, dev?.description || dev?.model);
			if (!dev?.forceOnOff && caps.controls.dimmable) {
				dimmableAddrs.push(addr);
			} else {
				skippedNonDimmable.push(addr);
			}
		}

		if (dimmableAddrs.length === 0) {
			const err: any = new Error('No dimmable devices found in this scene');
			err.statusCode = 400;
			throw err;
		}

		const levelByte = Math.round((pct / 100) * 255) as Byte;
		const cmd1: Byte = opts.fast ? 0x12 : 0x11;
		const dimmed: string[] = [];
		const failed: Array<{ address: string; error: string }> = [];

		await runPlmJob(
			`Setting Scene ${group} to ${pct}% (${dimmableAddrs.length} dimmer${dimmableAddrs.length === 1 ? '' : 's'})...`,
			async () => {
				for (const addr of dimmableAddrs) {
					try {
						const addrBytes = Utilities.toAddressArray(addr) as Byte[];
						await plm.sendStandardCommand(addrBytes, cmd1, levelByte);
						const now = new Date().toISOString();
						const updated = store.upsertDevice(addr, {
							online: true,
							level: pct,
							stateUpdatedAt: now,
							lastSeen: now
						});
						broadcastEvent('device-updated', updated);
						dimmed.push(addr);
					} catch (err: any) {
						failed.push({ address: addr, error: err?.message || 'Command failed' });
					}
				}
			}
		);

		if (dimmed.length === 0 && failed.length > 0) {
			throw new Error(`Failed to dim scene members: ${failed.map(f => `${f.address} (${f.error})`).join(', ')}`);
		}

		const now = new Date().toISOString();
		if (sc) {
			store.upsertScene(group, sc.name, undefined, { level: pct, stateUpdatedAt: now });
		}
		broadcastEvent('state-updated', { reason: 'scene-command', group, level: pct });
		emitSceneStateEvent({
			group,
			sceneName: sc?.name || `Scene ${group}`,
			areaName: sc?.areaName || (sc as any)?.floorName || '',
			room: sc?.room || '',
			topic: 'dim',
			status: 'on',
			level: pct,
			fast: !!opts.fast,
			source: 'remote',
			timestamp: now
		});
		return { mode: 'discrete', status: 'on', level: pct, dimmed, skippedNonDimmable, failed };
	}

	const status: 'on' | 'off' = opts.status === 'off' ? 'off' : 'on';
	const cmd1: Byte = status === 'on' ? (effectiveFast ? 0x12 : 0x11) : (effectiveFast ? 0x14 : 0x13);
	const cmd2: Byte = status === 'on' ? 0xFF : 0x00;
	await runPlmJob(`Sending Scene ${group} ${status.toUpperCase()}...`, async () => {
		await plm.sendAllLinkCommand(group as Byte, cmd1, cmd2);
	});
	const now = new Date().toISOString();
	const newLevel = status === 'on' ? 100 : 0;
	if (sc) {
		store.upsertScene(group, sc.name, undefined, { level: newLevel, stateUpdatedAt: now });
		broadcastEvent('state-updated', { reason: 'scene-command', group, level: newLevel });
	}
	emitSceneStateEvent({
		group,
		sceneName: sc?.name || `Scene ${group}`,
		areaName: sc?.areaName || (sc as any)?.floorName || '',
		room: sc?.room || '',
		topic: status,
		status,
		level: newLevel,
		fast: !!opts.fast,
		source: 'remote',
		timestamp: now
	});
	return { mode: 'all-link', status, level: newLevel };
}

/* Helper: write or update a link record in a device's EEPROM (handling High Water Mark cleanly) */
async function retryPlmOp<T>(label: string, fn: () => Promise<T>, maxAttempts: number = 2): Promise<T> {
	let lastErr: any;
	for (let attempt = 1; attempt <= maxAttempts; attempt++) {
		try {
			return await fn();
		} catch (err: any) {
			lastErr = err;
			const msg = String(err?.message || '');
			const isTimeout = /timeout|timed out/i.test(msg);
			if (!isTimeout || attempt >= maxAttempts) {
				throw new Error(`${label}: ${msg || 'command failed'}`);
			}
			await new Promise(r => setTimeout(r, 450));
		}
	}
	throw lastErr;
}

async function writeDeviceLink(
	plm: PLM,
	targetAddress: string,
	foreignAddress: string,
	group: number,
	isController: boolean,
	onLevelPct: number = 100,
	rampRate: number = 31,
	data3: number = 0x01
): Promise<void> {
	const addrBytes = Utilities.toAddressArray(targetAddress) as Byte[];
	const foreignBytes = Utilities.toAddressArray(foreignAddress) as Byte[];
	const device: any = new InsteonDevice(addrBytes, plm, { debug: false, syncInfo: false, syncLinks: false } as any);
	const links: any[] = await retryPlmOp(`Reading links from ${targetAddress}`, async () => (await device.syncLinks()) ?? []);

	const targetForeign = foreignAddress.toUpperCase();
	const onLevelByte = Math.round((Math.max(0, Math.min(100, onLevelPct)) / 100) * 255) as Byte;
	const rampByte = Math.max(0, Math.min(31, rampRate)) as Byte;
	const data3Byte = Math.max(1, Math.min(255, data3 || 1)) as Byte;
	const desiredOnLevel = isController ? (0x01 as Byte) : onLevelByte;
	const desiredRamp = isController ? (0x00 as Byte) : rampByte;
	const desiredData3 = isController ? (Math.max(1, group) as Byte) : data3Byte;

	// 1. Check if an active matching record already exists (skip if identical, otherwise update in place)
	const existing = links.find(l =>
		l.Type?.active &&
		Utilities.toAddressString(l.device).toUpperCase() === targetForeign &&
		l.group === group &&
		Boolean(l.Type?.control) === isController &&
		(isController || (l.data3 || 1) === data3Byte)
	);
	if (existing && existing.onLevel === desiredOnLevel && existing.rampRate === desiredRamp && (existing.data3 || 1) === desiredData3) {
		return;
	}

	let slotAddress: Byte[] | null = existing ? existing.address : null;
	let needNewHwm = false;

	// 2. Otherwise reuse first inactive/deleted slot
	if (!slotAddress) {
		const freeSlot = links.find(l => !l.Type?.active && !l.Type?.highWater);
		if (freeSlot) slotAddress = freeSlot.address;
	}

	// 3. Otherwise write at the current high water mark and advance HWM by 8 bytes
	if (!slotAddress) {
		const hwm = links.find(l => l.Type?.highWater);
		if (hwm) {
			slotAddress = hwm.address;
			needNewHwm = true;
		} else if (links.length > 0) {
			slotAddress = Utilities.nextLinkAddress(links[links.length - 1].address);
			needNewHwm = true;
		} else {
			slotAddress = [0x0F, 0xFF] as Byte[];
			needNewHwm = true;
		}
	}

	await retryPlmOp(`Writing link to ${targetAddress}`, () => device.modifyDatabase(slotAddress, {
		group: group as Byte,
		device: foreignBytes,
		onLevel: desiredOnLevel,
		rampRate: desiredRamp,
		data3: desiredData3,
		Type: {
			active: true,
			control: isController ? AllLinkRecordType.Controller : AllLinkRecordType.Responder,
			highWater: false
		}
	}));

	if (needNewHwm && slotAddress) {
		const nextHwm = Utilities.nextLinkAddress(slotAddress);
		await retryPlmOp(`Advancing HWM on ${targetAddress}`, () => device.clearDatabaseRecord(nextHwm, true));
	}
}

interface LinkedFlowNodeRef {
	id: string;
	type: string;
	kind: 'Device In' | 'Device Out' | 'Scene In' | 'Scene Out';
	name: string;
	flowId: string;
	flowName: string;
	disabled: boolean;
}

function collectLinkedFlowNodes(RED: Red): {
	devices: Record<string, LinkedFlowNodeRef[]>;
	scenes: Record<string, LinkedFlowNodeRef[]>;
} {
	const devices: Record<string, LinkedFlowNodeRef[]> = {};
	const scenes: Record<string, LinkedFlowNodeRef[]> = {};
	const eachNode = (RED.nodes as any)?.eachNode;
	if (typeof eachNode !== 'function') return { devices, scenes };

	const allNodes: any[] = [];
	try {
		eachNode((n: any) => { if (n) allNodes.push(n); });
	} catch {
		return { devices, scenes };
	}

	const tabNames = new Map<string, string>();
	const legacyDeviceAddr = new Map<string, string>();
	const legacySceneGroup = new Map<string, number>();

	for (const n of allNodes) {
		if (n.type === 'tab' || n.type === 'subflow') {
			tabNames.set(n.id, String(n.label || n.name || (n.type === 'subflow' ? 'Subflow' : 'Flow')));
		} else if (typeof n.type === 'string' && /^insteon.*device.*config$/.test(n.type)) {
			const addr = typeof n.address === 'string' ? n.address.trim().toUpperCase() : '';
			if (Utilities.validateAddress(addr)) legacyDeviceAddr.set(n.id, addr);
		} else if (n.type === 'insteon-manager-scene-config') {
			const g = Number(n.group ?? n.scene);
			if (Number.isInteger(g) && g >= 2 && g <= 254) legacySceneGroup.set(n.id, g);
		}
	}

	for (const n of allNodes) {
		if (n.type === 'insteon-manager-device-command' || n.type === 'insteon-manager-device-subscribe') {
			const rawDev = typeof n.device === 'string' ? n.device.trim() : '';
			const addr = Utilities.validateAddress(rawDev.toUpperCase())
				? rawDev.toUpperCase()
				: (legacyDeviceAddr.get(rawDev) || '');
			if (!addr) continue;
			const kind = n.type === 'insteon-manager-device-subscribe' ? 'Device In' : 'Device Out';
			const fallbackName = n.deviceName
				? `${n.deviceName} ${n.type === 'insteon-manager-device-subscribe' ? 'In' : 'Out'}`
				: kind;
			if (!devices[addr]) devices[addr] = [];
			devices[addr].push({
				id: n.id,
				type: n.type,
				kind,
				name: (n.name && String(n.name).trim()) ? String(n.name).trim() : fallbackName,
				flowId: n.z || '',
				flowName: tabNames.get(n.z) || '',
				disabled: !!n.d
			});
		} else if (n.type === 'insteon-manager-scene-command' || n.type === 'insteon-manager-scene-subscribe') {
			const rawSc = typeof n.scene === 'string' ? n.scene.trim() : String(n.scene || '').trim();
			let group: number | undefined;
			const m = rawSc.match(/^group:(\d+)$/i);
			if (m) group = parseInt(m[1], 10);
			else if (legacySceneGroup.has(rawSc)) group = legacySceneGroup.get(rawSc);
			else if (/^\d+$/.test(rawSc)) group = parseInt(rawSc, 10);
			if (!group || group < 2 || group > 254) continue;
			const key = String(group);
			const kind = n.type === 'insteon-manager-scene-subscribe' ? 'Scene In' : 'Scene Out';
			const fallbackName = n.sceneName
				? `${n.sceneName} ${n.type === 'insteon-manager-scene-subscribe' ? 'In' : 'Out'}`
				: kind;
			if (!scenes[key]) scenes[key] = [];
			scenes[key].push({
				id: n.id,
				type: n.type,
				kind,
				name: (n.name && String(n.name).trim()) ? String(n.name).trim() : fallbackName,
				flowId: n.z || '',
				flowName: tabNames.get(n.z) || '',
				disabled: !!n.d
			});
		}
	}

	return { devices, scenes };
}

async function applyDeviceSettingsOnHardware(device: any, settings: Record<string, any>, existingExt?: any): Promise<void> {
	const motionFlagKeys = ['occupancyMode', 'nightOnlyMode', 'onOnlyMode', 'motionLedEnabled'];
	const hasMotionFlag = motionFlagKeys.some(k => settings[k] !== undefined);
	for (const [key, val] of Object.entries(settings)) {
		switch (key) {
			case 'programLock': if (device.setProgramLock) await device.setProgramLock(!!val); break;
			case 'LEDonTX': if (device.setLEDonTX) await device.setLEDonTX(!!val); break;
			case 'resumeDim': if (device.setResumeDim) await device.setResumeDim(!!val); break;
			case 'loadSense': if (device.setLoadSense) await device.setLoadSense(!!val); break;
			case 'LEDDisabled': if (device.setLEDDisabled) await device.setLEDDisabled(!!val); break;
			case 'keyBeep': if (device.setKeyBeep) await device.setKeyBeep(!!val); break;
			case 'keypad8Button': if (device.setKeypad8Button) await device.setKeypad8Button(!!val); break;
			case 'rampRate': if (device.setRampRate) await device.setRampRate(Number(val) as Byte); break;
			case 'onLevel': if (device.setOnLevel) await device.setOnLevel(Number(val) as Byte); break;
			case 'triggerReversed': if (device.setTriggerReversed) await device.setTriggerReversed(!!val); break;
			case 'x10OnOff': if (device.setX10OnOff) await device.setX10OnOff(!!val); break;
			case 'relayFollowsSensor': if (device.setRelayFollowsSensor) await device.setRelayFollowsSensor(!!val); break;
			case 'relayMode':
				if (val === 'latching' && device.setRelayLatching) {
					await device.setRelayLatching();
				} else if (device.setRelayMomentary) {
					const m = val === 'momentaryModeB' ? 'modeB' : val === 'momentaryModeC' ? 'modeC' : 'modeA';
					await device.setRelayMomentary(m);
				}
				break;
			case 'momentaryDuration':
				if (device.setMomentaryDuration) await device.setMomentaryDuration(Number(val));
				break;
			case 'ledBrightness': if (device.setLEDBrightness) await device.setLEDBrightness(Number(val) as Byte); break;
			case 'motionCountdown': if (device.setMotionCountdown) await device.setMotionCountdown(Number(val) as Byte); break;
			case 'lightSensitivity': if (device.setLightSensitivity) await device.setLightSensitivity(Number(val) as Byte); break;
		}
	}
	if (hasMotionFlag && device.setConfig) {
		const cur = existingExt || {};
		const onOnlyMode = settings.onOnlyMode !== undefined ? !!settings.onOnlyMode : !cur.onCommandsOnlyDisabled;
		const nightOnlyMode = settings.nightOnlyMode !== undefined ? !!settings.nightOnlyMode : !cur.nightOnlyModeDisabled;
		const motionLedEnabled = settings.motionLedEnabled !== undefined ? !!settings.motionLedEnabled : (cur.LEDEnabled !== undefined ? !!cur.LEDEnabled : true);
		const occupancyMode = settings.occupancyMode !== undefined ? !!settings.occupancyMode : !!cur.onlyAfterTimeoutDisabled;
		await device.setConfig({
			onCommandsOnlyDisabled: !onOnlyMode,
			nightOnlyModeDisabled: !nightOnlyMode,
			LEDEnabled: motionLedEnabled,
			onlyAfterTimeoutDisabled: occupancyMode
		});
	}
}

const flushingPendingDevices = new Set<string>();
async function flushPendingWritesForDevice(RED: Red, address: string): Promise<void> {
	const addr = address.toUpperCase();
	if (flushingPendingDevices.has(addr)) return;
	flushingPendingDevices.add(addr);
	try {
		await runPlmJob(`Flushing queued writes to ${addr}...`, async () => {
			const store = getManagerStore(RED);
			const dev = store.getState().devices[addr];
			const queue = Array.isArray(dev?.pendingWrites) ? [...dev.pendingWrites] : [];
			if (queue.length === 0) return;
			const plm = getActivePlm();
			const addrBytes = Utilities.toAddressArray(addr) as Byte[];
			const cachedCat = dev?.cat ? (parseInt(dev.cat, 16) as Byte) : null;
			const cachedSubcat = dev?.subcat ? (parseInt(dev.subcat, 16) as Byte) : null;
			const DeviceClass: any = (cachedCat !== null && cachedSubcat !== null && (cachedCat > 0 || cachedSubcat > 0))
				? ((await Utilities.getDeviceClass(cachedCat, cachedSubcat)) || InsteonDevice)
				: null;
			const device: any = DeviceClass
				? new DeviceClass(addrBytes, plm, { debug: false, syncInfo: false, syncLinks: false } as any)
				: await plm.getDeviceInstance(addrBytes, { debug: false, syncInfo: false, syncLinks: false } as any);

			const remaining: typeof queue = [];
			for (const item of queue) {
				try {
					if (item.kind === 'settings' && item.settings) {
						await applyDeviceSettingsOnHardware(device, item.settings, dev?.extendedConfig);
					}
				} catch {
					remaining.push(item);
				}
			}

			let config: any = undefined;
			let extendedConfig: any = undefined;
			try { config = await device?.readConfig(); } catch {}
			try { extendedConfig = await device?.readExtendedConfig(); } catch {}

			const updated = store.upsertDevice(addr, {
				online: true,
				lastSeen: new Date().toISOString(),
				pendingWrites: remaining,
				...(config ? { config } : {}),
				...(extendedConfig ? { extendedConfig } : {})
			});
			broadcastEvent('device-updated', updated);
		});
	} finally {
		flushingPendingDevices.delete(addr);
	}
}

export function registerManagerRoutes(RED: Red): void {
	if (routesRegistered) return;
	routesRegistered = true;

	const store = getManagerStore(RED);
	const jsonBody = express.json({ limit: '15mb' });
	initDebugLog(RED);

	// Verbose API action logger (logs user intent, parameters, status code, duration, and errors)
	let apiReqSeq = 0;
	RED.httpAdmin.use('/insteon-manager/api', jsonBody, (req: Request, res: Response, next: any) => {
		const isAction = req.method !== 'GET' || req.path.includes('/backup/export') || req.path.includes('/scenes/discover');
		if (!isAction || req.path.startsWith('/debug/log')) {
			next();
			return;
		}
		const reqId = ++apiReqSeq;
		const t0 = Date.now();
		let safeBody: any = undefined;
		if (req.body && typeof req.body === 'object' && Object.keys(req.body).length > 0) {
			try {
				const raw = JSON.stringify(req.body);
				safeBody = raw.length > 2000 ? `${raw.slice(0, 2000)}...(${raw.length}b)` : req.body;
			} catch {}
		}
		logDebug('api.req', { reqId, method: req.method, path: req.path, ...(safeBody !== undefined ? { body: safeBody } : {}) });

		let respErr: string | undefined;
		const origJson = res.json.bind(res);
		(res as any).json = (body: any) => {
			if (body && typeof body === 'object' && body.ok === false && body.error) {
				respErr = String(body.error);
			}
			return origJson(body);
		};
		res.on('finish', () => {
			logDebug('api.res', {
				reqId,
				method: req.method,
				path: req.path,
				status: res.statusCode,
				ms: Date.now() - t0,
				...(respErr ? { error: respErr } : {})
			});
		});
		next();
	});

	// Debug log inspection, download, and reset endpoints
	RED.httpAdmin.get('/insteon-manager/api/debug/log', (req: Request, res: Response) => {
		const fp = getDebugLogPath(RED);
		if (req.query.download === '1' || req.query.download === 'true') {
			if (fs.existsSync(fp)) {
				res.setHeader('Content-Type', 'application/x-ndjson');
				res.setHeader('Content-Disposition', `attachment; filename="insteon-manager-debug-${new Date().toISOString().slice(0, 10)}.jsonl"`);
				res.sendFile(fp);
			} else {
				res.setHeader('Content-Type', 'application/x-ndjson');
				res.send('');
			}
			return;
		}
		const limit = Number(req.query.limit) || 200;
		const entries = getRecentDebugLogs(limit);
		let sizeBytes = 0;
		try { if (fs.existsSync(fp)) sizeBytes = fs.statSync(fp).size; } catch {}
		res.json({ ok: true, path: fp, sizeBytes, count: entries.length, entries });
	});

	RED.httpAdmin.delete('/insteon-manager/api/debug/log', (_req: Request, res: Response) => {
		clearDebugLog(RED);
		logDebug('debug.cleared', {});
		res.json({ ok: true });
	});

	// Register with @paulwieland/node-red-floorplan if installed (now and shortly after boot for load-order independence)
	ensureFloorplanProvider(RED);
	setTimeout(() => ensureFloorplanProvider(RED), 1500);

	// Serve full-screen Manager UI
	RED.httpAdmin.get('/insteon-manager', (_req: Request, res: Response) => {
		const uiPath = path.join(__dirname, 'ui', 'index.html');
		if (fs.existsSync(uiPath)) {
			res.sendFile(uiPath);
		} else {
			res.status(404).send('Insteon Manager UI not built yet.');
		}
	});

	// Serve uploaded area map images safely
	RED.httpAdmin.get('/insteon-manager/maps/:filename', (req: Request, res: Response) => {
		const safeName = path.basename(req.params.filename);
		const filePath = path.join(store.getMapsDir(), safeName);
		if (fs.existsSync(filePath)) {
			res.sendFile(filePath);
		} else {
			res.status(404).send('Map not found');
		}
	});

	// SSE live event stream
	RED.httpAdmin.get('/insteon-manager/api/events', (req: Request, res: Response) => {
		res.setHeader('Content-Type', 'text/event-stream');
		res.setHeader('Cache-Control', 'no-cache');
		res.setHeader('Connection', 'keep-alive');
		res.flushHeaders?.();
		res.write(`event: connected\ndata: ${JSON.stringify({ ok: true })}\n\n`);
		res.write(`event: queue-status\ndata: ${JSON.stringify(getPlmQueueStatus())}\n\n`);
		sseClients.add(res);

		const heartbeat = setInterval(() => {
			try { res.write(': ping\n\n'); } catch { clearInterval(heartbeat); sseClients.delete(res); }
		}, 25000);

		req.on('close', () => {
			clearInterval(heartbeat);
			sseClients.delete(res);
		});
	});

	// Instant cached state (<5ms, zero powerline traffic)
	RED.httpAdmin.get('/insteon-manager/api/state', (_req: Request, res: Response) => {
		const rawState = store.getState();
		const enrichedDevices: Record<string, any> = {};
		for (const [addr, dev] of Object.entries(rawState.devices)) {
			enrichedDevices[addr] = enrichDevice(dev);
		}
		res.json({
			connected: !!(activeModemNode?.plm?.connected),
			linking: linkingState,
			queue: getPlmQueueStatus(),
			flowNodes: collectLinkedFlowNodes(RED),
			state: {
				...rawState,
				devices: enrichedDevices
			}
		});
	});

	// Start continuous manual Set-Button linking mode (0x64: mode 0x03 = Either, 0x01 = Controller, 0x00 = Responder)
	// Holds PLM in linking mode across multiple Set-button links until manually exited or 10-minute timeout.
	RED.httpAdmin.post('/insteon-manager/api/plm/linking/start', jsonBody, async (req: Request, res: Response) => {
		// Default to 0x01 (PLM Controller) so 0x53 AllLinkingCompleted always reports real cat/subcat/firmware
		// and grants i2cs EEPROM read/write permission (same behavior as ISY994i).
		const mode = req.body?.mode !== undefined ? Number(req.body.mode) : 0x01;
		const group = req.body?.group !== undefined ? Number(req.body.group) : 0x01;
		try {
			const ack = await runPlmJob('Starting PLM linking mode...', async () => {
				const plm = getActivePlm();
				return plm.startLinking(mode as any, group as Byte);
			});
			if (!ack) {
				res.status(500).json({ ok: false, error: 'PLM rejected Start ALL-Linking command' });
				return;
			}
			clearLinkingTimers();
			const now = Date.now();
			linkingState = {
				active: true,
				mode,
				group,
				startedAt: new Date(now).toISOString(),
				expiresAt: new Date(now + LINKING_SESSION_TIMEOUT_MS).toISOString(),
				linkedDevices: []
			};
			linkingTimeout = setTimeout(() => {
				stopLinkingSession(RED, { sendCancel: true, reason: 'timeout' }).catch(() => {});
			}, LINKING_SESSION_TIMEOUT_MS);
			resetLinkingKeepalive();
			broadcastEvent('linking-status', linkingState);
			res.json({ ok: true, linking: linkingState });
		} catch (err: any) {
			res.status(500).json({ ok: false, error: err?.message || 'Failed to start linking mode' });
		}
	});

	// Exit manual Set-Button linking mode (0x65) and sync any devices linked during the session
	RED.httpAdmin.post('/insteon-manager/api/plm/linking/cancel', async (_req: Request, res: Response) => {
		try {
			getActivePlm();
			const synced = await stopLinkingSession(RED, { sendCancel: true, reason: 'manual' });
			res.json({ ok: true, linking: linkingState, syncedCount: synced.length });
		} catch (err: any) {
			res.status(500).json({ ok: false, error: err?.message || 'Failed to exit linking mode' });
		}
	});

	// Update device metadata / area placement (instant save, zero powerline traffic)
	RED.httpAdmin.put('/insteon-manager/api/devices/:address', jsonBody, async (req: Request, res: Response) => {
		const address = req.params.address.toUpperCase();
		const prevDev = store.getState().devices[address];
		const allowed: any = {};
		for (const key of ['name', 'areaName', 'room', 'role', 'masterAddress', 'areaId', 'x', 'y', 'notes', 'keypadMode', 'forceOnOff', 'cat', 'subcat', 'firmware']) {
			if (req.body[key] !== undefined) allowed[key] = req.body[key];
		}
		if (allowed.cat && allowed.subcat) {
			const c = parseInt(String(allowed.cat), 16) as Byte;
			const s = parseInt(String(allowed.subcat), 16) as Byte;
			const fw = allowed.firmware ? (parseInt(String(allowed.firmware), 16) as Byte) : (0x00 as Byte);
			const full: any = PLM.getFullDeviceInfo(c, s, fw);
			if (full) {
				allowed.model = full.name;
				allowed.description = full.description;
				allowed.deviceClass = full.class;
			}
		}
		// Keep areaName in sync when placed on an area map
		if (allowed.areaId && !allowed.areaName) {
			const area = store.getState().areas.find(a => a.id === allowed.areaId);
			if (area) allowed.areaName = area.name;
		}
		let updated = store.upsertDevice(address, allowed);

		// When "Treat as On/Off only" is enabled on a dimmer, also write fastest ramp rate (0x1F = 0.1s),
		// 100% local on-level (0xFF), and disable Resume Dim in EEPROM so physical paddle taps never dim the load.
		const caps = getDeviceCapabilities(updated.cat, updated.subcat, updated.description || updated.model);
		const needsOnOffEeprom = allowed.forceOnOff === true && caps.controls.dimmable && activeModemNode?.plm?.connected && (
			!prevDev?.forceOnOff ||
			updated.extendedConfig?.rampRate !== 31 ||
			updated.extendedConfig?.onLevel !== 255 ||
			!!updated.config?.resumeDim
		);
		if (needsOnOffEeprom) {
			try {
				updated = await runPlmJob(`Configuring On/Off-only EEPROM on ${address}...`, async () => {
					const plm = getActivePlm();
					const addrBytes = Utilities.toAddressArray(address) as Byte[];
					const c = updated.cat ? (parseInt(updated.cat, 16) as Byte) : (0x01 as Byte);
					const s = updated.subcat ? (parseInt(updated.subcat, 16) as Byte) : (0x20 as Byte);
					const DeviceClass: any = (await Utilities.getDeviceClass(c, s)) || InsteonDevice;
					const device: any = new DeviceClass(addrBytes, plm, { debug: false, syncInfo: false, syncLinks: false } as any);
					const toWrite: Record<string, any> = { rampRate: 31, onLevel: 255 };
					if (caps.operatingFlags.includes('resumeDim')) toWrite.resumeDim = false;
					await applyDeviceSettingsOnHardware(device, toWrite, updated.extendedConfig);
					let config: any = undefined;
					let extendedConfig: any = undefined;
					try { config = await device?.readConfig(); } catch {}
					try { extendedConfig = await device?.readExtendedConfig(); } catch {}
					return store.upsertDevice(address, {
						online: true,
						lastSeen: new Date().toISOString(),
						lastSynced: new Date().toISOString(),
						...(config ? { config } : {}),
						...(extendedConfig ? { extendedConfig } : {})
					});
				});
			} catch (err: any) {
				logDebug('warn', { ctx: 'forceOnOff-eeprom', address, error: err?.message || String(err) });
			}
		}

		broadcastEvent('device-updated', updated);
		res.json(updated);
	});

	// Lightweight non-mutating identify/ping for unknown peer addresses (does not add to store)
	RED.httpAdmin.post('/insteon-manager/api/identify/:address', async (req: Request, res: Response) => {
		const address = req.params.address.toUpperCase();
		try {
			const result = await runPlmJob(`Identifying ${address}...`, async () => {
				const plm = getActivePlm();
				const addrBytes = Utilities.toAddressArray(address) as Byte[];
				const raw: any = await plm.queryDeviceInfo(addrBytes, 5000);
				const full: any = PLM.getFullDeviceInfo(raw.cat, raw.subcat, raw.firmware);
				const catHex = `0x${raw.cat.toString(16).toUpperCase().padStart(2, '0')}`;
				const subcatHex = `0x${raw.subcat.toString(16).toUpperCase().padStart(2, '0')}`;
				const fwHex = `0x${raw.firmware.toString(16).toUpperCase().padStart(2, '0')}`;
				return {
					address,
					online: true,
					model: full?.name || 'Unknown Device',
					description: full?.description || `Cat ${catHex} / Subcat ${subcatHex}`,
					cat: catHex,
					subcat: subcatHex,
					firmware: fwHex
				};
			});
			res.json(result);
		} catch (err: any) {
			res.json({ address, online: false, error: err?.message || 'No response' });
		}
	});

	// Clear all unmanaged EEPROM link records from a device (preserves the active PLM and managed peer devices)
	RED.httpAdmin.delete('/insteon-manager/api/devices/:address/links', async (req: Request, res: Response) => {
		const address = req.params.address.toUpperCase();
		try {
			const { cleared, updated } = await runPlmJob(`Clearing unmanaged links on ${address}...`, async () => {
				const plm = getActivePlm();
				const plmAddr = Utilities.toAddressString(plm.info.id).toUpperCase();
				const curState = store.getState();
				const plmLinkedAddrs = new Set((curState.plm?.links || []).map(l => l.device.toUpperCase()));
				const addrBytes = Utilities.toAddressArray(address) as Byte[];
				const device: any = new InsteonDevice(addrBytes, plm, { debug: false, syncInfo: false, syncLinks: false } as any);
				const links: any[] = await retryPlmOp(`Reading links from ${address}`, async () => (await device.syncLinks()) ?? []);

				const seenSlots = new Set<string>();
				const toClear: any[] = [];
				for (const l of links) {
					if (!l.Type?.active || !Array.isArray(l.address) || l.address.length !== 2) continue;
					const peer = Utilities.toAddressString(l.device).toUpperCase();
					const isManaged = peer === plmAddr || (!!curState.devices[peer] && plmLinkedAddrs.has(peer));
					if (!peer || peer === '00.00.00' || isManaged) continue;
					const slotKey = `${l.address[0]}-${l.address[1]}`;
					if (seenSlots.has(slotKey)) continue;
					seenSlots.add(slotKey);
					toClear.push(l);
				}

				for (const rec of toClear) {
					await retryPlmOp(`Clearing unmanaged link on ${address}`, () => device.clearDatabaseRecord(rec.address, false));
				}

				const rawLinks = await retryPlmOp(`Re-reading links from ${address}`, async () => (await device.syncLinks()) ?? []);
				const refreshedLinks = rawLinks.map((l: any) => ({
					...l,
					deviceAddress: Array.isArray(l.device) ? Utilities.toAddressString(l.device) : l.device
				}));
				const nowIso = new Date().toISOString();
				const dev = store.upsertDevice(address, {
					online: true,
					lastSeen: nowIso,
					lastSynced: nowIso,
					links: refreshedLinks
				});
				broadcastEvent('device-updated', dev);
				return { cleared: toClear.length, updated: dev };
			});
			res.json({ ok: true, cleared, device: enrichDevice(updated) });
		} catch (err: any) {
			res.status(500).json({ ok: false, error: err?.message || 'Failed to clear unmanaged links' });
		}
	});

	// Deduplicate identical active (peer, group, role, data3) EEPROM link records on a device
	RED.httpAdmin.post('/insteon-manager/api/devices/:address/links/dedupe', async (req: Request, res: Response) => {
		const address = req.params.address.toUpperCase();
		try {
			const { removed, updated } = await runPlmJob(`Cleaning duplicate links on ${address}...`, async () => {
				const plm = getActivePlm();
				const addrBytes = Utilities.toAddressArray(address) as Byte[];
				const cachedDev = store.getState().devices[address];
				const cachedCat = cachedDev?.cat ? (parseInt(cachedDev.cat, 16) as Byte) : null;
				const cachedSubcat = cachedDev?.subcat ? (parseInt(cachedDev.subcat, 16) as Byte) : null;
				const DeviceClass: any = (cachedCat !== null && cachedSubcat !== null && (cachedCat > 0 || cachedSubcat > 0))
					? ((await Utilities.getDeviceClass(cachedCat, cachedSubcat)) || InsteonDevice)
					: null;
				const device: any = DeviceClass
					? new DeviceClass(addrBytes, plm, { debug: false, syncInfo: false, syncLinks: false } as any)
					: await plm.getDeviceInstance(addrBytes, { debug: false, syncInfo: false, syncLinks: false } as any);
				const links: any[] = await device.syncLinks() ?? [];

				const seenKeys = new Set<string>();
				const seenSlots = new Set<string>();
				const duplicates: any[] = [];
				for (const l of links) {
					if (!l.Type?.active || !Array.isArray(l.address) || l.address.length !== 2) continue;
					const slotKey = `${l.address[0]}-${l.address[1]}`;
					if (seenSlots.has(slotKey)) continue;
					seenSlots.add(slotKey);
					const peer = Utilities.toAddressString(l.device).toUpperCase();
					if (!peer || peer === '00.00.00') continue;
					const recKey = `${peer}:${l.group}:${l.Type.control ? 1 : 0}:${l.data3 ?? 0}`;
					if (seenKeys.has(recKey)) {
						duplicates.push(l);
					} else {
						seenKeys.add(recKey);
					}
				}

				for (const dup of duplicates) {
					await device.clearDatabaseRecord(dup.address, false);
				}

				const dev = await syncDeviceEepromUnlocked(RED, address);
				return { removed: duplicates.length, updated: dev };
			});
			res.json({ ok: true, removed, device: enrichDevice(updated) });
		} catch (err: any) {
			res.status(500).json({ ok: false, error: err?.message || 'Failed to clean duplicate device links' });
		}
	});

	// Edit a specific EEPROM link record's onLevel (%) and rampRate (0..31) in place
	RED.httpAdmin.put('/insteon-manager/api/devices/:address/links/:memAddr', jsonBody, async (req: Request, res: Response) => {
		const address = req.params.address.toUpperCase();
		const memHex = (req.params.memAddr || '').replace(/^0x/i, '').toUpperCase();
		if (!/^[0-9A-F]{4}$/.test(memHex)) {
			res.status(400).json({ ok: false, error: 'Invalid EEPROM memory address (expected 4 hex chars like 0FFF)' });
			return;
		}
		const onLevelPct = Number(req.body?.onLevel);
		const rampRate = Number(req.body?.rampRate);
		if (!Number.isFinite(onLevelPct) || onLevelPct < 0 || onLevelPct > 100 || !Number.isFinite(rampRate) || rampRate < 0 || rampRate > 31) {
			res.status(400).json({ ok: false, error: 'Invalid onLevel (0-100) or rampRate (0-31)' });
			return;
		}
		const memBytes: Byte[] = [parseInt(memHex.slice(0, 2), 16) as Byte, parseInt(memHex.slice(2, 4), 16) as Byte];
		try {
			const updated = await runPlmJob(`Updating link 0x${memHex} on ${address}...`, async () => {
				const plm = getActivePlm();
				const addrBytes = Utilities.toAddressArray(address) as Byte[];
				const cachedDev = store.getState().devices[address];
				const cachedCat = cachedDev?.cat ? (parseInt(cachedDev.cat, 16) as Byte) : null;
				const cachedSubcat = cachedDev?.subcat ? (parseInt(cachedDev.subcat, 16) as Byte) : null;
				const DeviceClass: any = (cachedCat !== null && cachedSubcat !== null && (cachedCat > 0 || cachedSubcat > 0))
					? ((await Utilities.getDeviceClass(cachedCat, cachedSubcat)) || InsteonDevice)
					: null;
				const device: any = DeviceClass
					? new DeviceClass(addrBytes, plm, { debug: false, syncInfo: false, syncLinks: false } as any)
					: await plm.getDeviceInstance(addrBytes, { debug: false, syncInfo: false, syncLinks: false } as any);
				const links: any[] = await device.syncLinks() ?? [];
				const rec = links.find(l => Array.isArray(l.address) && l.address[0] === memBytes[0] && l.address[1] === memBytes[1]);
				if (!rec) throw new Error(`EEPROM record 0x${memHex} not found on ${address}`);

				const onLevelByte = Math.round((onLevelPct / 100) * 255) as Byte;
				await device.modifyDatabase(memBytes, {
					group: rec.group as Byte,
					device: rec.device as Byte[],
					onLevel: onLevelByte,
					rampRate: Math.round(rampRate) as Byte,
					...(rec.data3 !== undefined ? { data3: rec.data3 as Byte } : {}),
					Type: {
						active: true,
						control: rec.Type?.control ? AllLinkRecordType.Controller : AllLinkRecordType.Responder,
						highWater: false
					}
				});
				return syncDeviceEepromUnlocked(RED, address);
			});
			res.json({ ok: true, device: enrichDevice(updated) });
		} catch (err: any) {
			res.status(500).json({ ok: false, error: err?.message || 'Failed to update device link' });
		}
	});

	// Configure KeypadLinc button toggle mode, direct LED state, or follow/off masks
	RED.httpAdmin.post('/insteon-manager/api/devices/:address/keypad-button', jsonBody, async (req: Request, res: Response) => {
		const address = req.params.address.toUpperCase();
		const button = Number(req.body?.button);
		if (!Number.isInteger(button) || button < 1 || button > 8) {
			res.status(400).json({ ok: false, error: 'Button must be an integer 1..8' });
			return;
		}
		const { toggleMode, ledOn, followMask, offMask } = req.body || {};
		try {
			const updated = await runPlmJob(`Configuring button ${button} on ${address}...`, async () => {
				const plm = getActivePlm();
				const addrBytes = Utilities.toAddressArray(address) as Byte[];
				const cachedDev = store.getState().devices[address];
				const cachedCat = cachedDev?.cat ? (parseInt(cachedDev.cat, 16) as Byte) : null;
				const cachedSubcat = cachedDev?.subcat ? (parseInt(cachedDev.subcat, 16) as Byte) : null;
				const DeviceClass: any = (cachedCat !== null && cachedSubcat !== null && (cachedCat > 0 || cachedSubcat > 0))
					? ((await Utilities.getDeviceClass(cachedCat, cachedSubcat)) || InsteonDevice)
					: null;
				const device: any = DeviceClass
					? new DeviceClass(addrBytes, plm, { debug: false, syncInfo: false, syncLinks: false } as any)
					: await plm.getDeviceInstance(addrBytes, { debug: false, syncInfo: false, syncLinks: false } as any);
				if (toggleMode && device.setButtonToggleMode) {
					await device.setButtonToggleMode(button as Byte, toggleMode);
				}
				if (typeof ledOn === 'boolean' && device.setButtonLed) {
					await device.setButtonLed(button as Byte, ledOn);
				}
				if (followMask !== undefined && device.setButtonFollowMask) {
					await device.setButtonFollowMask(button as Byte, Number(followMask) as Byte);
				}
				if (offMask !== undefined && device.setButtonOffMask) {
					await device.setButtonOffMask(button as Byte, Number(offMask) as Byte);
				}
				let extendedConfig: any = undefined;
				try { extendedConfig = await device?.readExtendedConfig(0x01); } catch {}
				return store.upsertDevice(address, {
					online: true,
					lastSeen: new Date().toISOString(),
					...(extendedConfig ? { extendedConfig } : {})
				});
			});
			broadcastEvent('device-updated', updated);
			res.json({ ok: true, device: enrichDevice(updated) });
		} catch (err: any) {
			res.status(500).json({ ok: false, error: err?.message || 'Failed to configure keypad button' });
		}
	});

	// Single-Device Restore: rewrite PLM link, all managed scene links, and saved settings to a replacement/reset device
	RED.httpAdmin.post('/insteon-manager/api/devices/:address/restore', async (req: Request, res: Response) => {
		const address = req.params.address.toUpperCase();
		const existing = store.getState().devices[address];
		if (!existing) {
			res.status(404).json({ ok: false, error: `Device ${address} not found` });
			return;
		}
		try {
			const report = await runPlmJob(`Restoring EEPROM & links for ${address}...`, async () => {
				const plm = getActivePlm();
				const plmAddr = Utilities.toAddressString(plm.info.id).toUpperCase();
				const addrBytes = Utilities.toAddressArray(address) as Byte[];
				const catByte = existing.cat ? (parseInt(existing.cat, 16) as Byte) : (0x01 as Byte);
				const subcatByte = existing.subcat ? (parseInt(existing.subcat, 16) as Byte) : (0x00 as Byte);
				const fwByte = existing.firmware ? (parseInt(existing.firmware, 16) as Byte) : (0x00 as Byte);

				let linksWritten = 0;
				let settingsWritten = 0;
				const errors: string[] = [];

				// 1. Ensure Group 1 PLM <-> Device links exist
				try {
					await plm.manageAllLinkRecord(addrBytes, 0x01 as Byte, AllLinkRecordOperation.ModifyFirstControllerFoundOrAdd, AllLinkRecordType.Controller, [catByte, subcatByte, fwByte]);
					await plm.manageAllLinkRecord(addrBytes, 0x01 as Byte, AllLinkRecordOperation.ModifyFirstResponderFoundOrAdd, AllLinkRecordType.Responder, [catByte, subcatByte, fwByte]);
					await writeDeviceLink(plm, address, plmAddr, 1, false, 100, 31, 1);
					await writeDeviceLink(plm, address, plmAddr, 1, true, 100, 31, 1);
					linksWritten += 2;
				} catch (e: any) {
					errors.push(`Group 1 PLM link: ${e?.message || 'failed'}`);
				}

				// 2. Rewrite all managed scene links involving this device
				const scenes = Object.values(store.getState().scenes || {});
				for (const sc of scenes) {
					const members = sc.members || [];
					const selfMembers = members.filter(m => m.address.toUpperCase() === address);
					if (selfMembers.length === 0) continue;

					for (const sm of selfMembers) {
						const btn = sm.button || 1;
						try {
							await plm.manageAllLinkRecord(addrBytes, sc.group as Byte, AllLinkRecordOperation.ModifyFirstControllerFoundOrAdd, AllLinkRecordType.Controller, [catByte, subcatByte, fwByte]);
							await writeDeviceLink(plm, address, plmAddr, sc.group, false, sm.onLevel ?? 100, sm.rampRate ?? 31, btn);
							linksWritten++;
						} catch (e: any) {
							errors.push(`Scene ${sc.group} PLM link: ${e?.message || 'failed'}`);
						}

						// Peer-to-peer links for controllers/responders in the scene
						if (sm.role === 'controller' || sm.role === 'both') {
							for (const peer of members) {
								const peerAddr = peer.address.toUpperCase();
								if (peerAddr === address || (peer.role !== 'responder' && peer.role !== 'both')) continue;
								try {
									await writeDeviceLink(plm, address, peerAddr, btn, true, 100, 31, btn);
									linksWritten++;
								} catch (e: any) {
									errors.push(`Scene ${sc.group} ctrl->${peerAddr}: ${e?.message || 'failed'}`);
								}
							}
						}
						if (sm.role === 'responder' || sm.role === 'both') {
							for (const peer of members) {
								const peerAddr = peer.address.toUpperCase();
								if (peerAddr === address || (peer.role !== 'controller' && peer.role !== 'both')) continue;
								try {
									await writeDeviceLink(plm, address, peerAddr, peer.button || 1, false, sm.onLevel ?? 100, sm.rampRate ?? 31, btn);
									linksWritten++;
								} catch (e: any) {
									errors.push(`Scene ${sc.group} resp<-${peerAddr}: ${e?.message || 'failed'}`);
								}
							}
						}
					}
				}

				// 3. Re-apply cached operating flags and extended config
				try {
					const device: any = await plm.getDeviceInstance(addrBytes, { debug: false, syncInfo: false, syncLinks: false } as any);
					const caps = getDeviceCapabilities(existing.cat, existing.subcat, existing.description || existing.model);
					const toApply: Record<string, any> = {};
					for (const k of caps.operatingFlags) {
						if (existing.config && existing.config[k] !== undefined) toApply[k] = existing.config[k];
					}
					for (const k of caps.extendedProperties) {
						if (existing.extendedConfig && existing.extendedConfig[k] !== undefined) toApply[k] = existing.extendedConfig[k];
					}
					if (Object.keys(toApply).length > 0) {
						await applyDeviceSettingsOnHardware(device, toApply);
						settingsWritten = Object.keys(toApply).length;
					}
				} catch (e: any) {
					errors.push(`Settings restore: ${e?.message || 'failed'}`);
				}

				await plm.syncLinks();
				if (activeModemNode) syncPlmSnapshotToStore(RED, activeModemNode);
				const updated = await syncDeviceEepromUnlocked(RED, address);
				return { ok: true, linksWritten, settingsWritten, errors, device: enrichDevice(updated) };
			});
			broadcastEvent('state-updated', { reason: 'device-restored', address });
			res.json(report);
		} catch (err: any) {
			res.status(500).json({ ok: false, error: err?.message || 'Device restore failed' });
		}
	});

	// Clear queued pending writes for a battery device
	RED.httpAdmin.delete('/insteon-manager/api/devices/:address/pending-writes', (req: Request, res: Response) => {
		const address = req.params.address.toUpperCase();
		const updated = store.upsertDevice(address, { pendingWrites: [] });
		broadcastEvent('device-updated', updated);
		res.json({ ok: true, device: enrichDevice(updated) });
	});

	// Delete a specific EEPROM link record from a device by its 2-byte memory address (e.g. "0FFF")
	RED.httpAdmin.delete('/insteon-manager/api/devices/:address/links/:memAddr', async (req: Request, res: Response) => {
		const address = req.params.address.toUpperCase();
		const memHex = (req.params.memAddr || '').replace(/^0x/i, '');
		if (!/^[0-9a-fA-F]{4}$/.test(memHex)) {
			res.status(400).json({ ok: false, error: 'Invalid EEPROM memory address (expected 4 hex chars like 0FFF)' });
			return;
		}
		const memBytes: Byte[] = [parseInt(memHex.slice(0, 2), 16) as Byte, parseInt(memHex.slice(2, 4), 16) as Byte];
		try {
			const updated = await runPlmJob(`Deleting link ${memHex.toUpperCase()} on ${address}...`, async () => {
				const plm = getActivePlm();
				const addrBytes = Utilities.toAddressArray(address) as Byte[];
				const device: any = new InsteonDevice(addrBytes, plm, { debug: false, syncInfo: false, syncLinks: false } as any);
				await retryPlmOp(`Deleting link 0x${memHex.toUpperCase()} on ${address}`, () => device.clearDatabaseRecord(memBytes, false));
				const rawLinks = await retryPlmOp(`Reading links from ${address}`, async () => (await device.syncLinks()) ?? []);
				const links = rawLinks.map((l: any) => ({
					...l,
					deviceAddress: Array.isArray(l.device) ? Utilities.toAddressString(l.device) : l.device
				}));
				const nowIso = new Date().toISOString();
				const dev = store.upsertDevice(address, {
					online: true,
					lastSeen: nowIso,
					lastSynced: nowIso,
					links
				});
				broadcastEvent('device-updated', dev);
				return dev;
			});
			res.json({ ok: true, device: enrichDevice(updated) });
		} catch (err: any) {
			res.status(500).json({ ok: false, error: err?.message || 'Failed to delete device link' });
		}
	});

	// Fast Ping / Identify (ID Request 0x10)
	RED.httpAdmin.post('/insteon-manager/api/devices/:address/ping', async (req: Request, res: Response) => {
		const address = req.params.address.toUpperCase();
		try {
			const updated = await runPlmJob(`Pinging ${address}...`, async () => {
				const plm = getActivePlm();
				const addrBytes = Utilities.toAddressArray(address) as Byte[];
				const raw: any = await plm.queryDeviceInfo(addrBytes, 5000);
				const full: any = PLM.getFullDeviceInfo(raw.cat, raw.subcat, raw.firmware);
				const catHex = `0x${raw.cat.toString(16).toUpperCase().padStart(2, '0')}`;
				const subcatHex = `0x${raw.subcat.toString(16).toUpperCase().padStart(2, '0')}`;
				const fwHex = `0x${raw.firmware.toString(16).toUpperCase().padStart(2, '0')}`;

				return store.upsertDevice(address, {
					online: true,
					unlinked: false,
					lastSeen: new Date().toISOString(),
					model: full?.name || 'Unknown Device',
					description: full?.description || `Cat ${catHex} / Subcat ${subcatHex}`,
					cat: catHex,
					subcat: subcatHex,
					firmware: fwHex,
					deviceClass: full?.class || 'InsteonDevice'
				});
			});

			broadcastEvent('device-updated', updated);
			res.json({ online: true, unlinked: false, device: updated });
		} catch (err: any) {
			const msg = err?.message || 'No response';
			const isUnlinked = /not linked to this plm/i.test(msg);
			const updated = store.upsertDevice(address, isUnlinked ? { online: true, unlinked: true } : { online: false });
			broadcastEvent('device-updated', updated);
			res.json({ online: isUnlinked, unlinked: isUnlinked, error: msg, device: updated });
		}
	});

	// Full on-demand device EEPROM sync (info + config + links -> cached immediately)
	RED.httpAdmin.post('/insteon-manager/api/devices/:address/sync', async (req: Request, res: Response) => {
		const address = req.params.address.toUpperCase();
		try {
			const updated = await syncDeviceEeprom(RED, address);
			res.json({ ok: true, device: updated });
		} catch (err: any) {
			const msg = err?.message || 'Device sync failed';
			const isUnlinked = /not linked to this plm/i.test(msg);
			const updated = store.upsertDevice(address, isUnlinked ? { online: true, unlinked: true } : { online: false });
			broadcastEvent('device-updated', updated);
			res.status(500).json({ ok: false, unlinked: isUnlinked, error: msg, device: enrichDevice(updated) });
		}
	});

	// Write device-specific EEPROM preferences / settings
	RED.httpAdmin.put('/insteon-manager/api/devices/:address/settings', jsonBody, async (req: Request, res: Response) => {
		const address = req.params.address.toUpperCase();
		const settings = req.body?.settings || {};
		const keys = Object.keys(settings);
		if (keys.length === 0) {
			res.json({ ok: true, unchanged: true, device: store.getState().devices[address] });
			return;
		}
		const existing = store.getState().devices[address];
		const caps = getDeviceCapabilities(existing?.cat, existing?.subcat, existing?.description || existing?.model);
		const allowedKeys = new Set([...caps.operatingFlags, ...caps.extendedProperties]);
		const invalidKeys = keys.filter(k => !allowedKeys.has(k));
		if (invalidKeys.length > 0) {
			res.status(400).json({
				ok: false,
				error: `Unsupported setting(s) for ${caps.label}: ${invalidKeys.join(', ')}`
			});
			return;
		}
		const queueIfSleeping = !!req.body?.queueIfSleeping;
		if (queueIfSleeping && caps.controls.batteryPowered) {
			const prevQueue = Array.isArray(existing?.pendingWrites) ? existing.pendingWrites : [];
			const item = {
				id: `pw-${Date.now()}`,
				kind: 'settings' as const,
				settings,
				queuedAt: new Date().toISOString()
			};
			const updated = store.upsertDevice(address, { pendingWrites: [...prevQueue, item] });
			broadcastEvent('device-updated', updated);
			res.json({ ok: true, queued: true, pendingCount: updated.pendingWrites?.length || 1, device: enrichDevice(updated) });
			return;
		}
		try {
			const updated = await runPlmJob(`Writing settings to ${address}...`, async () => {
				const plm = getActivePlm();
				const addrBytes = Utilities.toAddressArray(address) as Byte[];
				const cachedDev = store.getState().devices[address];
				const cachedCat = cachedDev?.cat ? (parseInt(cachedDev.cat, 16) as Byte) : null;
				const cachedSubcat = cachedDev?.subcat ? (parseInt(cachedDev.subcat, 16) as Byte) : null;
				const DeviceClass: any = (cachedCat !== null && cachedSubcat !== null && (cachedCat > 0 || cachedSubcat > 0))
					? ((await Utilities.getDeviceClass(cachedCat, cachedSubcat)) || InsteonDevice)
					: null;
				const device: any = DeviceClass
					? new DeviceClass(addrBytes, plm, { debug: false, syncInfo: false, syncLinks: false } as any)
					: await plm.getDeviceInstance(addrBytes, { debug: false, syncInfo: false, syncLinks: false } as any);

				await applyDeviceSettingsOnHardware(device, settings, existing?.extendedConfig);

				let config: any = undefined;
				let extendedConfig: any = undefined;
				try { config = await device?.readConfig(); } catch {}
				try { extendedConfig = await device?.readExtendedConfig(); } catch {}

				return store.upsertDevice(address, {
					online: true,
					lastSeen: new Date().toISOString(),
					lastSynced: new Date().toISOString(),
					...(settings.keypad8Button !== undefined ? { keypadMode: settings.keypad8Button ? 8 : 6 } : {}),
					...(config ? { config } : {}),
					...(extendedConfig ? { extendedConfig } : {})
				});
			});

			broadcastEvent('device-updated', updated);
			res.json({ ok: true, device: enrichDevice(updated) });
		} catch (err: any) {
			res.status(500).json({ ok: false, error: err?.message || 'Failed to write device settings' });
		}
	});

	// Query all wired devices (skips battery sensors & external PLMs/hubs)
	RED.httpAdmin.post('/insteon-manager/api/devices/query-all', async (_req: Request, res: Response) => {
		try {
			const summary = await queryAllWiredDevices(RED);
			res.json({ ok: true, ...summary });
		} catch (err: any) {
			res.status(500).json({ ok: false, error: err?.message || 'Query All failed' });
		}
	});

	// Query actual live hardware state via Status Request (0x19 0x00, plus 0x19 0x01 for Dual-Outlet & I/O Linc)
	RED.httpAdmin.post('/insteon-manager/api/devices/:address/status', async (req: Request, res: Response) => {
		const address = req.params.address.toUpperCase();
		try {
			const { level, outletState, sensorState, updated } = await querySingleDeviceStatus(RED, address);
			res.json({ ok: true, level, on: level > 0, outletState, sensorState, device: enrichDevice(updated) });
		} catch (err: any) {
			res.status(500).json({ ok: false, error: err?.message || 'Status query timed out' });
		}
	});

	// Direct device command (on, off, fast-on, fast-off, dim, beep, brighten, dim-step, start-dim-up/down, stop-dim, outlet-top/bottom)
	RED.httpAdmin.post('/insteon-manager/api/devices/:address/command', jsonBody, async (req: Request, res: Response) => {
		const address = req.params.address.toUpperCase();
		const { command, level } = req.body || {};
		const forceOnOff = !!store.getState().devices[address]?.forceOnOff;
		const pct = typeof level === 'number' ? Math.max(0, Math.min(100, level)) : 100;
		const levelByte = Math.round((pct / 100) * 255) as Byte;

		let cmd1: Byte = 0x11;
		let cmd2: Byte = levelByte;
		let newLevel: number | undefined = pct;
		let outletTarget: { outlet: 1 | 2; on: boolean } | null = null;

		if (forceOnOff && ['brighten', 'dim-step', 'start-dim-up', 'start-dim-down', 'stop-dim'].includes(command)) {
			res.status(400).json({ ok: false, error: 'Dimming is disabled for this device (On/Off Only mode)' });
			return;
		}

		switch (command) {
			case 'on':
				cmd1 = forceOnOff ? 0x12 : 0x11;
				cmd2 = forceOnOff ? 0xFF : levelByte;
				newLevel = forceOnOff ? 100 : pct;
				break;
			case 'off':
				cmd1 = forceOnOff ? 0x14 : 0x13;
				cmd2 = 0x00;
				newLevel = 0;
				break;
			case 'fast-on':
				cmd1 = 0x12;
				cmd2 = forceOnOff ? 0xFF : levelByte;
				newLevel = forceOnOff ? 100 : pct;
				break;
			case 'fast-off':
				cmd1 = 0x14;
				cmd2 = 0x00;
				newLevel = 0;
				break;
			case 'dim':
				if (forceOnOff) {
					const wantOn = pct > 0;
					cmd1 = wantOn ? 0x12 : 0x14;
					cmd2 = wantOn ? 0xFF : 0x00;
					newLevel = wantOn ? 100 : 0;
				} else {
					cmd1 = 0x11;
					cmd2 = levelByte;
					newLevel = pct;
				}
				break;
			case 'beep': cmd1 = 0x30; cmd2 = 0x00; newLevel = undefined; break;
			case 'brighten': cmd1 = 0x15; cmd2 = 0x00; newLevel = undefined; break;
			case 'dim-step': cmd1 = 0x16; cmd2 = 0x00; newLevel = undefined; break;
			case 'start-dim-up': cmd1 = 0x17; cmd2 = 0x01; newLevel = undefined; break;
			case 'start-dim-down': cmd1 = 0x17; cmd2 = 0x00; newLevel = undefined; break;
			case 'stop-dim': cmd1 = 0x18; cmd2 = 0x00; newLevel = undefined; break;
			case 'outlet-top-on': outletTarget = { outlet: 1, on: true }; newLevel = 100; break;
			case 'outlet-top-off': outletTarget = { outlet: 1, on: false }; newLevel = 0; break;
			case 'outlet-bottom-on': outletTarget = { outlet: 2, on: true }; newLevel = undefined; break;
			case 'outlet-bottom-off': outletTarget = { outlet: 2, on: false }; newLevel = undefined; break;
			default:
				res.status(400).json({ ok: false, error: `Unknown command: ${command}` });
				return;
		}

		try {
			const updated = await runPlmJob(`Sending ${command} to ${address}...`, async () => {
				const plm = getActivePlm();
				const addrBytes = Utilities.toAddressArray(address) as Byte[];
				const prev = store.getState().devices[address];
				const patch: any = {
					online: true,
					lastSeen: new Date().toISOString()
				};

				if (outletTarget) {
					const outCmd1: Byte = outletTarget.on ? 0x11 : 0x13;
					const outCmd2: Byte = outletTarget.on ? 0xFF : 0x00;
					if (outletTarget.outlet === 1) {
						await plm.sendStandardCommand(addrBytes, outCmd1, outCmd2);
					} else {
						const ext: Byte[] = new Array(13).fill(0x00) as Byte[];
						ext[0] = 0x02;
						ext.push(InsteonDevice.calulateChecksum(outCmd1, outCmd2, ext));
						await plm.sendExtendedCommand(addrBytes, outCmd1, outCmd2, ext);
					}
					const prevOut = prev?.outletState || { top: (prev?.level ?? 0) > 0, bottom: false };
					const nextOut = {
						top: outletTarget.outlet === 1 ? outletTarget.on : prevOut.top,
						bottom: outletTarget.outlet === 2 ? outletTarget.on : prevOut.bottom
					};
					patch.outletState = nextOut;
					patch.level = (nextOut.top || nextOut.bottom) ? 100 : 0;
					patch.stateUpdatedAt = new Date().toISOString();
				} else {
					await plm.sendStandardCommand(addrBytes, cmd1, cmd2);
					if (newLevel !== undefined) {
						patch.level = newLevel;
						patch.stateUpdatedAt = new Date().toISOString();
					} else if (command === 'brighten' || command === 'dim-step') {
						// Insteon 0x15/0x16 steps by 1/32 of full scale (~3.125%) — compute directly without a second status query
						const curLevel = typeof prev?.level === 'number' ? prev.level : 0;
						const stepPct = 100 / 32;
						patch.level = command === 'brighten'
							? Math.min(100, Math.round(curLevel + stepPct))
							: Math.max(0, Math.round(curLevel - stepPct));
						patch.stateUpdatedAt = new Date().toISOString();
					} else if (command === 'stop-dim') {
						try {
							const stPkt: any = await InsteonDevice.statusRequest(plm, addrBytes, 0x00);
							if (stPkt && typeof stPkt.cmd2 === 'number') {
								patch.level = Math.round((stPkt.cmd2 / 255) * 100);
								patch.stateUpdatedAt = new Date().toISOString();
							}
						} catch {}
					}
				}
				return store.upsertDevice(address, patch);
			});
			broadcastEvent('device-updated', updated);
			res.json({ ok: true, command, level: updated.level, on: (updated.level ?? 0) > 0, device: enrichDevice(updated) });
		} catch (err: any) {
			const msg = err?.message || 'Command failed';
			const existingDev = store.getState().devices[address];
			const caps = getDeviceCapabilities(existingDev?.cat, existingDev?.subcat, existingDev?.description || existingDev?.model);
			if (existingDev && !caps.controls.batteryPowered && /timeout|timed out|not linked/i.test(msg)) {
				const isUnlinked = /not linked to this plm/i.test(msg);
				const updated = store.upsertDevice(address, isUnlinked ? { online: true, unlinked: true } : { online: false });
				broadcastEvent('device-updated', updated);
			}
			res.status(500).json({ ok: false, error: msg });
		}
	});

	// Idempotent Add / Link Device
	RED.httpAdmin.post('/insteon-manager/api/devices/add', jsonBody, async (req: Request, res: Response) => {
		const rawAddress = (req.body?.address || '').trim().toUpperCase();
		const existing = store.getState().devices[rawAddress];
		const name = (req.body?.name || '').trim() || existing?.name || rawAddress;
		const areaName = (req.body?.areaName || '').trim() || existing?.areaName || '';
		const room = (req.body?.room || '').trim() || existing?.room || '';

		if (!Utilities.validateAddress(rawAddress)) {
			res.status(400).json({ ok: false, error: 'Invalid Insteon address (expected AA.BB.CC)' });
			return;
		}

		try {
			const { action, device } = await runPlmJob(`Linking & adding ${rawAddress}...`, async () => {
				const plm = getActivePlm();
				const addrBytes = Utilities.toAddressArray(rawAddress) as Byte[];

				// 1. Link FIRST if not already linked as PLM Controller on Group 1 OR if device previously rejected this PLM
				const currentLinks = await plm.syncLinks();
				const hasGroup1ControllerLink = currentLinks.some((l: any) =>
					Utilities.toAddressString(l.device).toUpperCase() === rawAddress &&
					l.group === 1 &&
					Number(l.type) === AllLinkRecordType.Controller
				);
				let act = 'imported';
				if (!hasGroup1ControllerLink || existing?.unlinked) {
					await plm.linkDevice(addrBytes);
					act = 'linked';
					await new Promise(r => setTimeout(r, 1500));
				}

				// Save the user's chosen name/area/room immediately once linked so it is never lost
				store.upsertDevice(rawAddress, { name, areaName, room, online: true, unlinked: false, lastSeen: new Date().toISOString() });

				// 2. Now identify model via ID Request (0x10)
				let full: any = undefined;
				let catHex: string | undefined;
				let subcatHex: string | undefined;
				let fwHex: string | undefined;
				try {
					const raw: any = await plm.queryDeviceInfo(addrBytes, 6000);
					full = PLM.getFullDeviceInfo(raw.cat, raw.subcat, raw.firmware);
					catHex = `0x${raw.cat.toString(16).toUpperCase().padStart(2, '0')}`;
					subcatHex = `0x${raw.subcat.toString(16).toUpperCase().padStart(2, '0')}`;
					fwHex = `0x${raw.firmware.toString(16).toUpperCase().padStart(2, '0')}`;
				} catch {}

				// 2b. Ensure reverse link (Device Controller G1 -> PLM Responder G1) so physical switch presses report to PLM
				try {
					const plmAddr = Utilities.toAddressString(plm.info.id);
					const catByte = catHex ? (parseInt(catHex, 16) as Byte) : (0x01 as Byte);
					const subcatByte = subcatHex ? (parseInt(subcatHex, 16) as Byte) : (0x00 as Byte);
					const fwByte = fwHex ? (parseInt(fwHex, 16) as Byte) : (0x00 as Byte);
					await plm.manageAllLinkRecord(
						addrBytes,
						0x01 as Byte,
						AllLinkRecordOperation.ModifyFirstResponderFoundOrAdd,
						AllLinkRecordType.Responder,
						[catByte, subcatByte, fwByte]
					);
					await writeDeviceLink(plm, rawAddress, plmAddr, 1, true, 100, 31, 1);
					await plm.syncLinks();
				} catch {}

				if (activeModemNode) {
					syncPlmSnapshotToStore(RED, activeModemNode);
				}

				// 3. Save identified metadata to persistent store immediately
				const dev = store.upsertDevice(rawAddress, {
					name,
					areaName,
					room,
					online: true,
					unlinked: false,
					lastSeen: new Date().toISOString(),
					...(full ? { model: full.name, description: full.description, deviceClass: full.class } : {}),
					...(catHex ? { cat: catHex } : {}),
					...(subcatHex ? { subcat: subcatHex } : {}),
					...(fwHex ? { firmware: fwHex } : {})
				});
				return { action: act, device: dev };
			});

			broadcastEvent('state-updated', { reason: 'device-added', address: rawAddress });
			res.json({ ok: true, action, device });

			// Kick off background EEPROM sync queued cleanly behind any active PLM work
			setTimeout(() => {
				syncDeviceEeprom(RED, rawAddress).catch(() => {});
			}, 500);
		} catch (err: any) {
			res.status(500).json({ ok: false, error: err?.message || 'Failed to add device' });
		}
	});

	// Remove device (unlinks if online, always cleans PLM EEPROM & store)
	RED.httpAdmin.delete('/insteon-manager/api/devices/:address', async (req: Request, res: Response) => {
		const address = req.params.address.toUpperCase();
		try {
			const deletedPlmLinks = await runPlmJob(`Removing ${address}...`, async () => {
				const plm = getActivePlm();
				const addrBytes = Utilities.toAddressArray(address) as Byte[];

				// Try remote unlink if device responds
				let online = false;
				try {
					await plm.queryDeviceInfo(addrBytes, 3000);
					online = true;
				} catch {}

				if (online) {
					try { await plm.unlinkDevice(addrBytes); } catch {}
				}

				// Remove all remaining PLM link records for this address
				const currentLinks = await plm.syncLinks();
				const matching = currentLinks.filter((l: any) => Utilities.toAddressString(l.device).toUpperCase() === address);
				for (const link of matching) {
					await plm.deleteLink(addrBytes, link.group, link.type);
				}

				await plm.syncLinks();
				if (activeModemNode) {
					syncPlmSnapshotToStore(RED, activeModemNode);
				}
				// Clean up any hidden keypad backlight dummy scenes belonging to this device
				for (const sc of Object.values(store.getState().scenes || {})) {
					if (sc.kind === 'keypad-backlight' && (sc.keypadAddress || '').toUpperCase() === address) {
						store.deleteScene(sc.group);
					}
				}
				store.deleteDevice(address);
				return matching.length;
			});

			broadcastEvent('state-updated', { reason: 'device-removed', address });
			res.json({ ok: true, deletedPlmLinks });
		} catch (err: any) {
			res.status(500).json({ ok: false, error: err?.message || 'Failed to remove device' });
		}
	});

	// Helper: adapt a link's onLevel / rampRate / button when moving between different device hardware types
	function adaptLinkForTargetCaps(
		link: { group: number; isController: boolean; onLevelPct: number; rampRate: number; data3: number },
		srcCaps: ReturnType<typeof getDeviceCapabilities>,
		dstCaps: ReturnType<typeof getDeviceCapabilities>,
		assumptions: Set<string>,
		warnings: string[],
		label: string
	): { skip?: boolean; group: number; isController: boolean; onLevelPct: number; rampRate: number; data3: number } {
		let { group, isController, onLevelPct, rampRate, data3 } = link;

		// Keypad -> non-Keypad: secondary button links (btn > 1 or controller group > 1) cannot map to a single-button switch
		if (srcCaps.controls.keypad && !dstCaps.controls.keypad) {
			if ((!isController && data3 > 1) || (isController && group > 1)) {
				warnings.push(`Skipped secondary keypad button link (${label}, G${group}/Btn ${data3}) — target ${dstCaps.label} has no secondary buttons.`);
				return { skip: true, group, isController, onLevelPct, rampRate, data3 };
			}
		}

		// Non-Keypad -> Keypad: ensure primary load links explicitly target Button 1
		if (!srcCaps.controls.keypad && dstCaps.controls.keypad) {
			if (data3 === 0 || data3 > 1) {
				data3 = 1;
				assumptions.add(`Mapped primary load links to Button 1 on ${dstCaps.label}.`);
			}
		}

		// Dimmer -> On/Off Switch: collapse partial dim levels (>0%) to 100% and instant ramp (31)
		if (srcCaps.controls.dimmable && !dstCaps.controls.dimmable && !isController) {
			const clamped = onLevelPct > 0 ? 100 : 0;
			if (clamped !== onLevelPct || rampRate !== 31) {
				onLevelPct = clamped;
				rampRate = 31;
				assumptions.add(`Converted dim levels/ramp rates to On/Off (100% / instant) for ${dstCaps.label}.`);
			}
		}

		// On/Off Switch -> Dimmer: non-zero on-level defaults to 100% with fast ramp (31)
		if (!srcCaps.controls.dimmable && dstCaps.controls.dimmable && !isController) {
			onLevelPct = onLevelPct > 0 ? 100 : 0;
			if (rampRate === 0) rampRate = 31;
			assumptions.add(`Set responder level to 100% (0.1s ramp) when upgrading On/Off switch to ${dstCaps.label}.`);
		}

		return { group, isController, onLevelPct, rampRate, data3 };
	}

	function extractNormalizedLinks(rawLinks: any[] | undefined): Array<{ group: number; device: string; isController: boolean; onLevelPct: number; rampRate: number; data3: number }> {
		const out: Array<{ group: number; device: string; isController: boolean; onLevelPct: number; rampRate: number; data3: number }> = [];
		const seen = new Set<string>();
		for (const l of (rawLinks || [])) {
			if (l?.Type && !l.Type.active) continue;
			const peer = (l?.deviceAddress || (Array.isArray(l?.device) ? Utilities.toAddressString(l.device) : l?.device) || '').toUpperCase();
			if (!peer || peer === '00.00.00' || !Utilities.validateAddress(peer)) continue;
			const isController = l?.Type ? Boolean(l.Type.control) : Boolean(l?.isController);
			const group = Number(l?.group ?? 1);
			const onLevelPct = typeof l?.onLevelPct === 'number'
				? l.onLevelPct
				: (typeof l?.onLevel === 'number' ? Math.round((l.onLevel / 255) * 100) : 100);
			const rampRate = typeof l?.rampRate === 'number' ? l.rampRate : 31;
			const data3 = typeof l?.data3 === 'number' ? l.data3 : 1;
			const key = `${peer}:${group}:${isController ? 1 : 0}:${data3}`;
			if (seen.has(key)) continue;
			seen.add(key);
			out.push({ group, device: peer, isController, onLevelPct, rampRate, data3 });
		}
		return out;
	}

	// Replace a failed device (oldAddr -> newAddr): migrate PLM links, device EEPROM links, peer EEPROMs, scenes, metadata, and compatible settings
	RED.httpAdmin.post('/insteon-manager/api/devices/:address/replace', jsonBody, async (req: Request, res: Response) => {
		const oldAddr = req.params.address.toUpperCase();
		const newAddr = (req.body?.newAddress || '').trim().toUpperCase();
		const clearOldFromPlm = req.body?.clearOldFromPlm !== false;
		const keepOldRecord = !!req.body?.keepOldRecord;

		if (!Utilities.validateAddress(newAddr)) {
			res.status(400).json({ ok: false, error: 'Invalid replacement Insteon address (expected AA.BB.CC)' });
			return;
		}
		if (newAddr === oldAddr) {
			res.status(400).json({ ok: false, error: 'Replacement address must be different from the current device address' });
			return;
		}
		const oldDev = store.getState().devices[oldAddr];
		if (!oldDev) {
			res.status(404).json({ ok: false, error: `Device ${oldAddr} not found` });
			return;
		}

		try {
			const report = await runPlmJob(`Replacing ${oldAddr} with ${newAddr}...`, async () => {
				const plm = getActivePlm();
				const plmAddr = Utilities.toAddressString(plm.info.id).toUpperCase();
				const oldBytes = Utilities.toAddressArray(oldAddr) as Byte[];
				const newBytes = Utilities.toAddressArray(newAddr) as Byte[];
				const assumptions = new Set<string>();
				const warnings: string[] = [];
				const peersUpdated: string[] = [];
				const peersFailed: Array<{ address: string; error: string }> = [];
				let linksWrittenToNew = 0;
				let settingsTransferred = 0;

				// 1. Ensure new device is linked to PLM and identified
				const currentPlmLinks = await plm.syncLinks();
				const newHasPlmLink = currentPlmLinks.some((l: any) => Utilities.toAddressString(l.device).toUpperCase() === newAddr && l.group === 1);
				if (!newHasPlmLink) {
					try {
						await plm.linkDevice(newBytes);
						await new Promise(r => setTimeout(r, 1500));
					} catch (e: any) {
						warnings.push(`Remote link to ${newAddr} failed (${e?.message || 'error'}) — attempting direct EEPROM writes anyway.`);
					}
				}

				let newCat = oldDev.cat;
				let newSubcat = oldDev.subcat;
				let newFw = oldDev.firmware;
				let newFull: any = undefined;
				try {
					const raw: any = await plm.queryDeviceInfo(newBytes, 6000);
					newFull = PLM.getFullDeviceInfo(raw.cat, raw.subcat, raw.firmware);
					newCat = `0x${raw.cat.toString(16).toUpperCase().padStart(2, '0')}`;
					newSubcat = `0x${raw.subcat.toString(16).toUpperCase().padStart(2, '0')}`;
					newFw = `0x${raw.firmware.toString(16).toUpperCase().padStart(2, '0')}`;
				} catch {
					warnings.push(`Could not query model info from ${newAddr}; assuming same hardware profile as ${oldAddr}.`);
				}

				const oldCaps = getDeviceCapabilities(oldDev.cat, oldDev.subcat, oldDev.description || oldDev.model);
				const newCaps = getDeviceCapabilities(newCat, newSubcat, newFull?.description || newFull?.name);
				const catByte = newCat ? (parseInt(newCat, 16) as Byte) : (0x01 as Byte);
				const subcatByte = newSubcat ? (parseInt(newSubcat, 16) as Byte) : (0x00 as Byte);
				const fwByte = newFw ? (parseInt(newFw, 16) as Byte) : (0x00 as Byte);

				// 2. Write PLM links for newAddr matching all PLM links oldAddr had
				const oldPlmLinks = currentPlmLinks.filter((l: any) => Utilities.toAddressString(l.device).toUpperCase() === oldAddr);
				for (const l of oldPlmLinks) {
					const isCtrl = Number(l.type) === AllLinkRecordType.Controller;
					const op = isCtrl ? AllLinkRecordOperation.ModifyFirstControllerFoundOrAdd : AllLinkRecordOperation.ModifyFirstResponderFoundOrAdd;
					const recType = isCtrl ? AllLinkRecordType.Controller : AllLinkRecordType.Responder;
					await plm.manageAllLinkRecord(newBytes, Number(l.group) as Byte, op, recType, [catByte, subcatByte, fwByte]);
				}
				// Ensure Group 1 Controller & Responder links exist on PLM
				await plm.manageAllLinkRecord(newBytes, 0x01 as Byte, AllLinkRecordOperation.ModifyFirstControllerFoundOrAdd, AllLinkRecordType.Controller, [catByte, subcatByte, fwByte]);
				await plm.manageAllLinkRecord(newBytes, 0x01 as Byte, AllLinkRecordOperation.ModifyFirstResponderFoundOrAdd, AllLinkRecordType.Responder, [catByte, subcatByte, fwByte]);

				// 3. Write adapted device EEPROM links from oldDev.links onto newAddr
				const oldLinks = extractNormalizedLinks(oldDev.links);
				for (const l of oldLinks) {
					const adapted = adaptLinkForTargetCaps(l, oldCaps, newCaps, assumptions, warnings, `${l.device}`);
					if (adapted.skip) continue;
					try {
						await writeDeviceLink(plm, newAddr, l.device, adapted.group, adapted.isController, adapted.onLevelPct, adapted.rampRate, adapted.data3);
						linksWrittenToNew++;
					} catch (e: any) {
						warnings.push(`Failed writing link ${l.device} G${adapted.group} to ${newAddr}: ${e?.message || 'error'}`);
					}
				}
				// Ensure PLM Group 1 links on newAddr even if oldDev had no cached links
				if (oldLinks.length === 0) {
					await writeDeviceLink(plm, newAddr, plmAddr, 1, false, 100, 31, 1);
					await writeDeviceLink(plm, newAddr, plmAddr, 1, true, 100, 31, 1);
					linksWrittenToNew += 2;
				}

				// 4. Update all linked peer devices' EEPROMs (oldAddr -> newAddr)
				const peerSet = new Set<string>();
				for (const l of oldLinks) {
					if (l.device !== plmAddr && l.device !== oldAddr && l.device !== newAddr) peerSet.add(l.device);
				}
				for (const [pAddr, pDev] of Object.entries(store.getState().devices)) {
					if (pAddr === oldAddr || pAddr === newAddr || pAddr === plmAddr || pDev?.cat === '0x03') continue;
					if ((pDev.links || []).some((l: any) => l.Type?.active && (l.deviceAddress || '').toUpperCase() === oldAddr)) {
						peerSet.add(pAddr);
					}
				}

				for (const peerAddr of peerSet) {
					if (!store.getState().devices[peerAddr] || store.getState().devices[peerAddr]?.cat === '0x03') continue;
					try {
						const peerBytes = Utilities.toAddressArray(peerAddr) as Byte[];
						const peerInst: any = await plm.getDeviceInstance(peerBytes, { debug: false, syncInfo: false, syncLinks: false } as any);
						const peerLinks: any[] = await peerInst.syncLinks() ?? [];
						const matching = peerLinks.filter(l => l.Type?.active && Utilities.toAddressString(l.device).toUpperCase() === oldAddr);
						for (const rec of matching) {
							await peerInst.modifyDatabase(rec.address, {
								group: rec.group as Byte,
								device: newBytes,
								onLevel: rec.onLevel as Byte,
								rampRate: rec.rampRate as Byte,
								...(rec.data3 !== undefined ? { data3: rec.data3 as Byte } : {}),
								Type: {
									active: true,
									control: rec.Type.control ? AllLinkRecordType.Controller : AllLinkRecordType.Responder,
									highWater: false
								}
							});
						}
						if (matching.length > 0) {
							await syncDeviceEepromUnlocked(RED, peerAddr);
							peersUpdated.push(peerAddr);
						}
					} catch (e: any) {
						peersFailed.push({ address: peerAddr, error: e?.message || 'Unreachable / timed out' });
					}
				}

				// 5. Transfer compatible operating flags & extended settings
				try {
					const newInst: any = await plm.getDeviceInstance(newBytes, { debug: false, syncInfo: false, syncLinks: false } as any);
					const toApply: Record<string, any> = {};
					for (const k of newCaps.operatingFlags) {
						if (oldDev.config && oldDev.config[k] !== undefined) toApply[k] = oldDev.config[k];
					}
					for (const k of newCaps.extendedProperties) {
						if (oldDev.extendedConfig && oldDev.extendedConfig[k] !== undefined) toApply[k] = oldDev.extendedConfig[k];
					}
					if (Object.keys(toApply).length > 0) {
						await applyDeviceSettingsOnHardware(newInst, toApply);
						settingsTransferred = Object.keys(toApply).length;
					}
				} catch (e: any) {
					warnings.push(`Settings transfer warning: ${e?.message || 'failed'}`);
				}

				// 6. Clean oldAddr from PLM EEPROM if requested
				if (clearOldFromPlm) {
					for (const l of oldPlmLinks) {
						try { await plm.deleteLink(oldBytes, l.group, l.type); } catch {}
					}
				}

				// 7. Transfer metadata & update scenes in persistent store
				store.upsertDevice(newAddr, {
					name: oldDev.name === oldAddr ? newAddr : oldDev.name,
					areaName: oldDev.areaName,
					room: oldDev.room,
					role: oldDev.role,
					areaId: oldDev.areaId ?? null,
					x: oldDev.x ?? null,
					y: oldDev.y ?? null,
					notes: oldDev.notes,
					...(newCaps.controls.keypad && oldDev.keypadMode ? { keypadMode: oldDev.keypadMode } : {}),
					...(newFull ? { model: newFull.name, description: newFull.description, deviceClass: newFull.class } : {}),
					...(newCat ? { cat: newCat } : {}),
					...(newSubcat ? { subcat: newSubcat } : {}),
					...(newFw ? { firmware: newFw } : {})
				});

				let scenesUpdated = 0;
				for (const sc of Object.values(store.getState().scenes || {})) {
					if (sc.kind === 'keypad-backlight' && (sc.keypadAddress || '').toUpperCase() === oldAddr) {
						if (newCaps.controls.keypad) {
							store.upsertScene(sc.group, sc.name, (sc.members || []).map(m => ({ ...m, address: newAddr })), { keypadAddress: newAddr });
							scenesUpdated++;
						} else {
							store.deleteScene(sc.group);
							warnings.push(`Removed keypad backlight scene Group ${sc.group} because ${newCaps.label} is not a keypad.`);
						}
						continue;
					}
					const members = sc.members || [];
					if (members.some(m => m.address.toUpperCase() === oldAddr)) {
						const updatedMembers = members
							.map(m => {
								if (m.address.toUpperCase() !== oldAddr) return m;
								if (!newCaps.controls.keypad && (m.button || 1) > 1) return null;
								const lvl = (!newCaps.controls.dimmable && (m.onLevel ?? 100) > 0) ? 100 : (m.onLevel ?? 100);
								return { ...m, address: newAddr, onLevel: lvl, ...(!newCaps.controls.keypad ? { button: undefined } : {}) };
							})
							.filter(Boolean) as SceneMember[];
						store.upsertScene(sc.group, sc.name, updatedMembers);
						scenesUpdated++;
					}
				}

				if (!keepOldRecord) {
					store.deleteDevice(oldAddr);
				}

				await plm.syncLinks();
				if (activeModemNode) syncPlmSnapshotToStore(RED, activeModemNode);
				const updatedNew = await syncDeviceEepromUnlocked(RED, newAddr);

				return {
					ok: true,
					oldAddress: oldAddr,
					newAddress: newAddr,
					linksWrittenToNew,
					peersUpdated,
					peersFailed,
					scenesUpdated,
					settingsTransferred,
					assumptions: [...assumptions],
					warnings,
					device: enrichDevice(updatedNew)
				};
			});

			broadcastEvent('state-updated', { reason: 'device-replaced', oldAddr, newAddr });
			res.json(report);
		} catch (err: any) {
			res.status(500).json({ ok: false, error: err?.message || 'Device replacement failed' });
		}
	});

	// Swap two existing managed devices (addrA <-> addrB): swaps roles, links, peer links, scenes, metadata, and compatible settings
	RED.httpAdmin.post('/insteon-manager/api/devices/:address/swap', jsonBody, async (req: Request, res: Response) => {
		const addrA = req.params.address.toUpperCase();
		const addrB = (req.body?.targetAddress || '').trim().toUpperCase();

		if (!Utilities.validateAddress(addrB) || addrB === addrA) {
			res.status(400).json({ ok: false, error: 'Select a valid second managed device to swap with' });
			return;
		}
		const devA = store.getState().devices[addrA];
		const devB = store.getState().devices[addrB];
		if (!devA || !devB) {
			res.status(404).json({ ok: false, error: 'Both devices must exist in Insteon Manager to swap' });
			return;
		}

		try {
			const report = await runPlmJob(`Swapping ${addrA} <-> ${addrB}...`, async () => {
				const plm = getActivePlm();
				const plmAddr = Utilities.toAddressString(plm.info.id).toUpperCase();
				const bytesA = Utilities.toAddressArray(addrA) as Byte[];
				const bytesB = Utilities.toAddressArray(addrB) as Byte[];
				const capsA = getDeviceCapabilities(devA.cat, devA.subcat, devA.description || devA.model);
				const capsB = getDeviceCapabilities(devB.cat, devB.subcat, devB.description || devB.model);
				const assumptions = new Set<string>();
				const warnings: string[] = [];
				const peersUpdated: string[] = [];
				const peersFailed: Array<{ address: string; error: string }> = [];

				// 1. Read fresh links from both devices before mutating
				const instA: any = await plm.getDeviceInstance(bytesA, { debug: false, syncInfo: false, syncLinks: false } as any);
				const instB: any = await plm.getDeviceInstance(bytesB, { debug: false, syncInfo: false, syncLinks: false } as any);
				const rawLinksA: any[] = await instA.syncLinks() ?? [];
				const rawLinksB: any[] = await instB.syncLinks() ?? [];
				const linksA = extractNormalizedLinks(rawLinksA);
				const linksB = extractNormalizedLinks(rawLinksB);

				// 2. Swap references in third-party peer devices (single pass per peer: A->B and B->A)
				const thirdPartyPeers = new Set<string>();
				for (const l of [...linksA, ...linksB]) {
					if (l.device !== plmAddr && l.device !== addrA && l.device !== addrB) thirdPartyPeers.add(l.device);
				}
				for (const [pAddr, pDev] of Object.entries(store.getState().devices)) {
					if (pAddr === addrA || pAddr === addrB || pAddr === plmAddr || pDev?.cat === '0x03') continue;
					if ((pDev.links || []).some((l: any) => l.Type?.active && [addrA, addrB].includes((l.deviceAddress || '').toUpperCase()))) {
						thirdPartyPeers.add(pAddr);
					}
				}

				for (const peerAddr of thirdPartyPeers) {
					if (!store.getState().devices[peerAddr] || store.getState().devices[peerAddr]?.cat === '0x03') continue;
					try {
						const peerBytes = Utilities.toAddressArray(peerAddr) as Byte[];
						const peerInst: any = await plm.getDeviceInstance(peerBytes, { debug: false, syncInfo: false, syncLinks: false } as any);
						const peerLinks: any[] = await peerInst.syncLinks() ?? [];
						let changed = false;
						for (const rec of peerLinks) {
							if (!rec.Type?.active) continue;
							const target = Utilities.toAddressString(rec.device).toUpperCase();
							if (target !== addrA && target !== addrB) continue;
							const nextBytes = target === addrA ? bytesB : bytesA;
							await peerInst.modifyDatabase(rec.address, {
								group: rec.group as Byte,
								device: nextBytes,
								onLevel: rec.onLevel as Byte,
								rampRate: rec.rampRate as Byte,
								...(rec.data3 !== undefined ? { data3: rec.data3 as Byte } : {}),
								Type: {
									active: true,
									control: rec.Type.control ? AllLinkRecordType.Controller : AllLinkRecordType.Responder,
									highWater: false
								}
							});
							changed = true;
						}
						if (changed) {
							await syncDeviceEepromUnlocked(RED, peerAddr);
							peersUpdated.push(peerAddr);
						}
					} catch (e: any) {
						peersFailed.push({ address: peerAddr, error: e?.message || 'Unreachable / timed out' });
					}
				}

				// 3. Helper to replace non-PLM/scene links on a device with the other device's adapted links
				const rewriteDeviceWithOtherLinks = async (
					targetAddr: string,
					targetInst: any,
					targetExistingRaw: any[],
					targetCaps: ReturnType<typeof getDeviceCapabilities>,
					sourceAddr: string,
					sourceLinks: ReturnType<typeof extractNormalizedLinks>,
					sourceCaps: ReturnType<typeof getDeviceCapabilities>
				) => {
					// Clear existing active non-Group-1-PLM records first
					for (const rec of targetExistingRaw) {
						if (!rec.Type?.active || !Array.isArray(rec.address)) continue;
						const peer = Utilities.toAddressString(rec.device).toUpperCase();
						if (peer === plmAddr && rec.group === 1) continue;
						await targetInst.clearDatabaseRecord(rec.address, false);
					}
					// Write adapted source links (remapping self-references sourceAddr <-> targetAddr)
					for (const l of sourceLinks) {
						const remappedPeer = l.device === targetAddr ? sourceAddr : l.device;
						if (remappedPeer === plmAddr && l.group === 1) continue;
						const adapted = adaptLinkForTargetCaps(l, sourceCaps, targetCaps, assumptions, warnings, `${targetAddr}<-${remappedPeer}`);
						if (adapted.skip) continue;
						await writeDeviceLink(plm, targetAddr, remappedPeer, adapted.group, adapted.isController, adapted.onLevelPct, adapted.rampRate, adapted.data3);
					}
				};

				await rewriteDeviceWithOtherLinks(addrA, instA, rawLinksA, capsA, addrB, linksB, capsB);
				await rewriteDeviceWithOtherLinks(addrB, instB, rawLinksB, capsB, addrA, linksA, capsA);

				// 4. Swap PLM scene links (group >= 2)
				const plmLinks = await plm.syncLinks();
				const sceneLinksA = plmLinks.filter((l: any) => l.group >= 2 && Utilities.toAddressString(l.device).toUpperCase() === addrA);
				const sceneLinksB = plmLinks.filter((l: any) => l.group >= 2 && Utilities.toAddressString(l.device).toUpperCase() === addrB);
				for (const l of [...sceneLinksA, ...sceneLinksB]) {
					try { await plm.deleteLink(l.device, l.group, l.type); } catch {}
				}
				const catA = devA.cat ? (parseInt(devA.cat, 16) as Byte) : (0x01 as Byte);
				const subA = devA.subcat ? (parseInt(devA.subcat, 16) as Byte) : (0x00 as Byte);
				const fwA = devA.firmware ? (parseInt(devA.firmware, 16) as Byte) : (0x00 as Byte);
				const catB = devB.cat ? (parseInt(devB.cat, 16) as Byte) : (0x01 as Byte);
				const subB = devB.subcat ? (parseInt(devB.subcat, 16) as Byte) : (0x00 as Byte);
				const fwB = devB.firmware ? (parseInt(devB.firmware, 16) as Byte) : (0x00 as Byte);

				for (const l of sceneLinksB) {
					const isCtrl = Number(l.type) === AllLinkRecordType.Controller;
					await plm.manageAllLinkRecord(bytesA, l.group, isCtrl ? AllLinkRecordOperation.ModifyFirstControllerFoundOrAdd : AllLinkRecordOperation.ModifyFirstResponderFoundOrAdd, isCtrl ? AllLinkRecordType.Controller : AllLinkRecordType.Responder, [catA, subA, fwA]);
				}
				for (const l of sceneLinksA) {
					const isCtrl = Number(l.type) === AllLinkRecordType.Controller;
					await plm.manageAllLinkRecord(bytesB, l.group, isCtrl ? AllLinkRecordOperation.ModifyFirstControllerFoundOrAdd : AllLinkRecordOperation.ModifyFirstResponderFoundOrAdd, isCtrl ? AllLinkRecordType.Controller : AllLinkRecordType.Responder, [catB, subB, fwB]);
				}

				// 5. Swap metadata & scene memberships in store
				const metaA = { name: devA.name, areaName: devA.areaName, room: devA.room, role: devA.role, areaId: devA.areaId ?? null, x: devA.x ?? null, y: devA.y ?? null, notes: devA.notes };
				const metaB = { name: devB.name, areaName: devB.areaName, room: devB.room, role: devB.role, areaId: devB.areaId ?? null, x: devB.x ?? null, y: devB.y ?? null, notes: devB.notes };
				store.upsertDevice(addrA, metaB);
				store.upsertDevice(addrB, metaA);

				let scenesUpdated = 0;
				for (const sc of Object.values(store.getState().scenes || {})) {
					const members = sc.members || [];
					if (!members.some(m => [addrA, addrB].includes(m.address.toUpperCase()))) continue;
					const swapped = members.map(m => {
						const u = m.address.toUpperCase();
						if (u === addrA) return { ...m, address: addrB };
						if (u === addrB) return { ...m, address: addrA };
						return m;
					});
					const extra: any = {};
					if (sc.keypadAddress?.toUpperCase() === addrA) extra.keypadAddress = addrB;
					else if (sc.keypadAddress?.toUpperCase() === addrB) extra.keypadAddress = addrA;
					store.upsertScene(sc.group, sc.name, swapped, extra);
					scenesUpdated++;
				}

				await plm.syncLinks();
				if (activeModemNode) syncPlmSnapshotToStore(RED, activeModemNode);
				await syncDeviceEepromUnlocked(RED, addrA);
				await syncDeviceEepromUnlocked(RED, addrB);

				return {
					ok: true,
					addrA,
					addrB,
					peersUpdated,
					peersFailed,
					scenesUpdated,
					assumptions: [...assumptions],
					warnings
				};
			});

			broadcastEvent('state-updated', { reason: 'devices-swapped', addrA, addrB });
			res.json(report);
		} catch (err: any) {
			res.status(500).json({ ok: false, error: err?.message || 'Device swap failed' });
		}
	});

	// Export full backup JSON (includes PLM links AND every device's full link table & settings for complete restore)
	RED.httpAdmin.get('/insteon-manager/api/backup/export', (_req: Request, res: Response) => {
		const state = store.getState();
		const plmAddr = (activeModemNode?.plm?.info?.id && activeModemNode.plm.info.id.some((b: number) => b !== 0))
			? Utilities.toAddressString(activeModemNode.plm.info.id)
			: (state.plm?.address || 'UNKNOWN');

		const deviceLinks: Record<string, Array<{ group: number; device: string; isController: boolean; onLevelPct: number; rampRate: number; data3: number }>> = {};
		for (const [addr, dev] of Object.entries(state.devices || {})) {
			const normalized = extractNormalizedLinks(dev.links);
			if (normalized.length > 0) {
				deviceLinks[addr] = normalized;
			}
		}

		const backup = {
			format: 'insteon-manager-backup',
			version: 2,
			exportedAt: new Date().toISOString(),
			sourcePlm: {
				address: plmAddr,
				firmware: state.plm?.firmware || null
			},
			areas: state.areas || [],
			devices: state.devices || {},
			scenes: state.scenes || {},
			plmLinks: state.plm?.links || [],
			deviceLinks
		};

		const dateTag = new Date().toISOString().slice(0, 10);
		const safeAddr = plmAddr.replace(/[^A-Za-z0-9]/g, '');
		res.setHeader('Content-Type', 'application/json');
		res.setHeader('Content-Disposition', `attachment; filename="insteon-backup-${safeAddr}-${dateTag}.json"`);
		res.send(JSON.stringify(backup, null, 2));
	});

	// Import / Restore backup (supports metadata-only, PLM EEPROM restore, and old-PLM -> new-PLM device migration)
	RED.httpAdmin.post('/insteon-manager/api/backup/import', jsonBody, async (req: Request, res: Response) => {
		const backup = req.body?.backup;
		const restorePlmLinks = !!req.body?.restorePlmLinks;
		const migrateDevices = !!req.body?.migrateDevices;
		const oldPlmOverride = (req.body?.oldPlmAddress || '').trim().toUpperCase();

		if (!backup || typeof backup !== 'object') {
			res.status(400).json({ ok: false, error: 'Missing backup JSON payload' });
			return;
		}

		const report: any = {
			ok: true,
			metadataRestored: { areas: 0, devices: 0, scenes: 0 },
			plmLinksWritten: 0,
			plmLinkErrors: [] as string[],
			devicesMigrated: [] as string[],
			devicesFailed: [] as Array<{ address: string; error: string }>
		};

		try {
			// 1. Restore metadata (areas, devices, scenes) into persistent store
			const backupAreas = Array.isArray(backup.areas) ? backup.areas : (Array.isArray(backup.floors) ? backup.floors : []);
			if (backupAreas.length > 0) {
				const existingIds = new Set(store.getState().areas.map(a => a.id));
				for (const a of backupAreas) {
					if (a && a.name && !existingIds.has(a.id)) {
						store.addArea(a.name);
						report.metadataRestored.areas++;
					}
				}
			}

			if (backup.devices && typeof backup.devices === 'object') {
				for (const [addrKey, dev] of Object.entries<any>(backup.devices)) {
					const addr = (dev?.address || addrKey || '').toUpperCase();
					if (!Utilities.validateAddress(addr)) continue;
					store.upsertDevice(addr, {
						name: dev.name || addr,
						areaName: dev.areaName ?? dev.floorName,
						room: dev.room,
						role: dev.role,
						areaId: dev.areaId ?? dev.floorId ?? null,
						x: dev.x ?? null,
						y: dev.y ?? null,
						notes: dev.notes,
						...(dev.keypadMode === 6 || dev.keypadMode === 8 ? { keypadMode: dev.keypadMode } : {}),
						...(dev.forceOnOff !== undefined ? { forceOnOff: !!dev.forceOnOff } : {}),
						...(dev.model ? { model: dev.model } : {}),
						...(dev.description ? { description: dev.description } : {}),
						...(dev.cat ? { cat: dev.cat } : {}),
						...(dev.subcat ? { subcat: dev.subcat } : {}),
						...(dev.firmware ? { firmware: dev.firmware } : {}),
						...(dev.deviceClass ? { deviceClass: dev.deviceClass } : {}),
						...(dev.config ? { config: dev.config } : {}),
						...(dev.extendedConfig ? { extendedConfig: dev.extendedConfig } : {}),
						...(Array.isArray(dev.links) && dev.links.length > 0 ? { links: dev.links } : {})
					});
					report.metadataRestored.devices++;
				}
			}

			if (backup.scenes && typeof backup.scenes === 'object') {
				for (const [grpKey, sc] of Object.entries<any>(backup.scenes)) {
					const g = Number(sc?.group ?? grpKey);
					if (!isNaN(g) && g >= 2 && g <= 254) {
						const scAreaName = sc?.areaName !== undefined ? sc.areaName : sc?.floorName;
						store.upsertScene(g, sc?.name || `Scene ${g}`, Array.isArray(sc?.members) ? sc.members : [], {
							...(scAreaName !== undefined ? { areaName: scAreaName } : {}),
							...(sc?.room !== undefined ? { room: sc.room } : {}),
							...(sc?.notes !== undefined ? { notes: sc.notes } : {}),
							...(sc?.allowDiscreteBrightness !== undefined ? { allowDiscreteBrightness: !!sc.allowDiscreteBrightness } : {}),
							...(sc?.hidden !== undefined ? { hidden: !!sc.hidden } : {}),
							...(sc?.kind !== undefined ? { kind: sc.kind } : {}),
							...(sc?.keypadAddress !== undefined ? { keypadAddress: String(sc.keypadAddress).toUpperCase() } : {}),
							...(sc?.keypadButton !== undefined ? { keypadButton: Number(sc.keypadButton) } : {})
						});
						report.metadataRestored.scenes++;
					}
				}
			}

			// 2. Hardware Restore: Write PLM link database to the active PLM EEPROM
			const plmLinks: any[] = Array.isArray(backup.plmLinks) ? backup.plmLinks : [];
			if (restorePlmLinks || migrateDevices) {
				await runPlmJob('Restoring backup to PLM & devices...', async () => {
					const plm = getActivePlm();
					const newPlmAddr = Utilities.toAddressString(plm.info.id).toUpperCase();
					const oldPlmAddr = (oldPlmOverride || backup.sourcePlm?.address || '').toUpperCase();

					if (restorePlmLinks && plmLinks.length > 0) {
						for (const l of plmLinks) {
							const devAddr = String(l.device || '').toUpperCase();
							if (!Utilities.validateAddress(devAddr)) continue;
							try {
								const addrBytes = Utilities.toAddressArray(devAddr) as Byte[];
								const devMeta = store.getState().devices[devAddr];
								const catByte = devMeta?.cat ? (parseInt(devMeta.cat, 16) as Byte) : (0x01 as Byte);
								const subcatByte = devMeta?.subcat ? (parseInt(devMeta.subcat, 16) as Byte) : (0x00 as Byte);
								const fwByte = devMeta?.firmware ? (parseInt(devMeta.firmware, 16) as Byte) : (0x00 as Byte);
								const isCtrl = Number(l.type) === AllLinkRecordType.Controller;
								const op = isCtrl
									? AllLinkRecordOperation.ModifyFirstControllerFoundOrAdd
									: AllLinkRecordOperation.ModifyFirstResponderFoundOrAdd;
								const recType = isCtrl ? AllLinkRecordType.Controller : AllLinkRecordType.Responder;

								await plm.manageAllLinkRecord(addrBytes, Number(l.group) as Byte, op, recType, [catByte, subcatByte, fwByte]);
								report.plmLinksWritten++;
							} catch (err: any) {
								report.plmLinkErrors.push(`${devAddr} G${l.group}: ${err?.message || 'write failed'}`);
							}
						}
						await plm.syncLinks();
						if (activeModemNode) syncPlmSnapshotToStore(RED, activeModemNode);
					}

					// 3. Hardware Migration: Replace old PLM ID -> new PLM ID in each online device's EEPROM
					if (migrateDevices) {
						const uniqueDevices = new Set<string>();
						for (const l of plmLinks) {
							const a = String(l.device || '').toUpperCase();
							if (Utilities.validateAddress(a)) uniqueDevices.add(a);
						}
						if (backup.devices && typeof backup.devices === 'object') {
							for (const a of Object.keys(backup.devices)) {
								const u = a.toUpperCase();
								if (Utilities.validateAddress(u) && backup.devices[a]?.cat !== '0x03') uniqueDevices.add(u);
							}
						}

						const newPlmBytes = Utilities.toAddressArray(newPlmAddr) as Byte[];

						for (const devAddr of uniqueDevices) {
							try {
								const addrBytes = Utilities.toAddressArray(devAddr) as Byte[];
								// Ensure the new PLM is authorized on i2cs devices first if not already responding
								let device: any;
								try {
									device = await plm.getDeviceInstance(addrBytes, { debug: false, syncInfo: false, syncLinks: false } as any);
								} catch {
									await plm.linkDevice(addrBytes);
									await new Promise(r => setTimeout(r, 1200));
									device = await plm.getDeviceInstance(addrBytes, { debug: false, syncInfo: false, syncLinks: false } as any);
								}

								const devLinks: any[] = await device.syncLinks() ?? [];
								let updatedAny = false;

								// If migrating from a different PLM ID, rewrite all old PLM records in-place to the new PLM ID
								if (oldPlmAddr && oldPlmAddr !== newPlmAddr && Utilities.validateAddress(oldPlmAddr)) {
									const oldRecords = devLinks.filter(l =>
										l.Type?.active &&
										Utilities.toAddressString(l.device).toUpperCase() === oldPlmAddr
									);
									for (const rec of oldRecords) {
										await device.modifyDatabase(rec.address, {
											group: rec.group as Byte,
											device: newPlmBytes,
											onLevel: rec.onLevel as Byte,
											rampRate: rec.rampRate as Byte,
											Type: {
												active: true,
												control: rec.Type.control ? AllLinkRecordType.Controller : AllLinkRecordType.Responder,
												highWater: false
											}
										});
										updatedAny = true;
									}
								}

								// Also restore every link from the device's backed-up link table (remapping oldPlmAddr -> newPlmAddr)
								const backedUpDevLinks = Array.isArray(backup.deviceLinks?.[devAddr])
									? backup.deviceLinks[devAddr]
									: extractNormalizedLinks(backup.devices?.[devAddr]?.links);

								if (backedUpDevLinks.length > 0) {
									for (const l of backedUpDevLinks) {
										const targetPeer = (oldPlmAddr && l.device.toUpperCase() === oldPlmAddr) ? newPlmAddr : l.device.toUpperCase();
										await writeDeviceLink(
											plm,
											devAddr,
											targetPeer,
											Number(l.group),
											Boolean(l.isController),
											typeof l.onLevelPct === 'number' ? l.onLevelPct : 100,
											typeof l.rampRate === 'number' ? l.rampRate : 31,
											typeof l.data3 === 'number' ? l.data3 : 1
										);
									}
									updatedAny = true;
								}

								// Fallback: ensure every backup PLM link for this device has its counterpart in the device EEPROM
								const expectedForDev = plmLinks.filter(l => String(l.device || '').toUpperCase() === devAddr);
								if (!updatedAny && expectedForDev.length > 0) {
									for (const l of expectedForDev) {
										// If PLM is Controller (1), device must be Responder (false); if PLM is Responder (0), device must be Controller (true)
										const devIsController = !(l.type === 1 || l.type === AllLinkRecordType.Controller);
										await writeDeviceLink(plm, devAddr, newPlmAddr, Number(l.group), devIsController, 100, 31);
									}
								}

								await syncDeviceEepromUnlocked(RED, devAddr);
								report.devicesMigrated.push(devAddr);
							} catch (err: any) {
								report.devicesFailed.push({ address: devAddr, error: err?.message || 'Unreachable / timed out' });
							}
						}
					}
				});
			}

			broadcastEvent('state-updated', { reason: 'backup-restored' });
			res.json(report);
		} catch (err: any) {
			res.status(500).json({ ok: false, error: err?.message || 'Restore failed', report });
		}
	});

	// Sync PLM EEPROM link database
	RED.httpAdmin.post('/insteon-manager/api/plm/sync', async (_req: Request, res: Response) => {
		try {
			await runPlmJob('Syncing PLM link database...', async () => {
				const plm = getActivePlm();
				await plm.syncLinks();
				if (activeModemNode) {
					syncPlmSnapshotToStore(RED, activeModemNode);
				}
			});
			res.json({ ok: true, state: store.getState() });
		} catch (err: any) {
			res.status(500).json({ ok: false, error: err?.message || 'PLM sync failed' });
		}
	});

	// Deduplicate identical (device, group, type) link records in PLM EEPROM
	RED.httpAdmin.post('/insteon-manager/api/plm/dedupe', async (_req: Request, res: Response) => {
		try {
			const removed = await runPlmJob('Cleaning duplicate PLM links...', async () => {
				const plm = getActivePlm();
				const links = await plm.syncLinks();
				const seen = new Set<string>();
				const duplicates: any[] = [];

				for (const l of links) {
					const key = `${Utilities.toAddressString(l.device)}:${l.group}:${l.type}`;
					if (seen.has(key)) {
						duplicates.push(l);
					} else {
						seen.add(key);
					}
				}

				for (const dup of duplicates) {
					await plm.deleteLink(dup.device, dup.group, dup.type);
				}

				await plm.syncLinks();
				if (activeModemNode) {
					syncPlmSnapshotToStore(RED, activeModemNode);
				}
				return duplicates.length;
			});
			res.json({ ok: true, removed, state: store.getState() });
		} catch (err: any) {
			res.status(500).json({ ok: false, error: err?.message || 'Dedupe failed' });
		}
	});

/* Helper: delete all active links on a device matching (foreignAddress, group) */
async function deleteDeviceLinksForGroup(
	plm: PLM,
	targetAddress: string,
	foreignAddress: string,
	group: number,
	opts?: { isController?: boolean; data3?: number }
): Promise<void> {
	const addrBytes = Utilities.toAddressArray(targetAddress) as Byte[];
	const device: any = new InsteonDevice(addrBytes, plm, { debug: false, syncInfo: false, syncLinks: false } as any);
	const links: any[] = await retryPlmOp(`Reading links from ${targetAddress}`, async () => (await device.syncLinks()) ?? []);
	const targetForeign = foreignAddress.toUpperCase();
	const matches = links.filter(l =>
		l.Type?.active &&
		Utilities.toAddressString(l.device).toUpperCase() === targetForeign &&
		l.group === group &&
		(opts?.isController === undefined || Boolean(l.Type?.control) === opts.isController) &&
		(opts?.data3 === undefined || (l.data3 || 1) === opts.data3)
	);
	for (const m of matches) {
		await retryPlmOp(`Deleting link on ${targetAddress}`, () => device.clearDatabaseRecord(m.address, false));
	}
}

/* Helper: discover adoptable scenes from cached device EEPROM links (zero powerline traffic) */
function discoverAdoptableScenes(store: InsteonManagerStore) {
	const state = store.getState();
	const plmAddr = (state.plm?.address || '').toUpperCase();
	const devices = state.devices || {};
	const discovered: any[] = [];

	// Build a set of member-address signatures for every scene already managed on this PLM
	const existingMemberSets = new Set<string>();
	for (const sc of Object.values(state.scenes || {})) {
		const addrs = (sc.members && sc.members.length > 0)
			? sc.members.map(m => m.address.toUpperCase())
			: (state.plm?.links || []).filter(l => l.group === sc.group).map(l => l.device.toUpperCase());
		const uniqueSorted = [...new Set(addrs)].sort();
		if (uniqueSorted.length >= 2) {
			existingMemberSets.add(uniqueSorted.join(','));
		}
	}

	const inferMemberLocation = (memberAddrs: string[]) => {
		const areas = new Set<string>();
		const rooms = new Set<string>();
		for (const a of memberAddrs) {
			const d = devices[a];
			if (!d) continue;
			const areaObj = (state.areas || []).find(ar => ar.id === d.areaId);
			const aLabel = (d.areaName || areaObj?.name || '').trim();
			const rLabel = (d.room || '').trim();
			if (aLabel) areas.add(aLabel);
			if (rLabel) rooms.add(rLabel);
		}
		return {
			suggestedAreaName: areas.size === 1 ? [...areas][0] : '',
			suggestedRoom: rooms.size === 1 ? [...rooms][0] : ''
		};
	};

	// 1. Discover cross-linked device-to-device clusters (e.g. 3-way / 4-way switch pairs on Group 1)
	const adj = new Map<string, Set<string>>();
	const edgeInfo = new Map<string, { onLevel: number; rampRate: number; isController: boolean }>();

	for (const [addr, dev] of Object.entries(devices)) {
		if (dev?.cat === '0x03') continue; // Exclude external PLMs/Hubs from 3-way switch clustering
		for (const l of (dev.links || [])) {
			if (!l.Type?.active || l.group !== 1) continue;
			const peer = (l.deviceAddress || '').toUpperCase();
			if (!peer || peer === '00.00.00' || peer === plmAddr || peer === addr) continue;
			if (!devices[peer] || devices[peer]?.cat === '0x03') continue;
			if (!adj.has(addr)) adj.set(addr, new Set());
			if (!adj.has(peer)) adj.set(peer, new Set());
			adj.get(addr)!.add(peer);
			adj.get(peer)!.add(addr);
			if (!l.Type.control) {
				edgeInfo.set(addr, {
					onLevel: typeof l.onLevel === 'number' ? Math.round((l.onLevel / 255) * 100) : 100,
					rampRate: typeof l.rampRate === 'number' ? l.rampRate : 31,
					isController: false
				});
			}
		}
	}

	const visited = new Set<string>();
	for (const start of adj.keys()) {
		if (visited.has(start)) continue;
		const comp: string[] = [];
		const q = [start];
		visited.add(start);
		while (q.length) {
			const cur = q.shift()!;
			comp.push(cur);
			for (const nxt of (adj.get(cur) || [])) {
				if (!visited.has(nxt)) { visited.add(nxt); q.push(nxt); }
			}
		}
		if (comp.length >= 2) {
			const compSorted = [...comp].sort();
			if (existingMemberSets.has(compSorted.join(','))) continue;
			const members: SceneMember[] = compSorted.map(a => {
				const d = devices[a];
				const info = edgeInfo.get(a);
				const hasCtrl = (d.links || []).some((l: any) => l.Type?.active && l.Type?.control && l.group === 1 && comp.includes((l.deviceAddress || '').toUpperCase()));
				const hasResp = (d.links || []).some((l: any) => l.Type?.active && !l.Type?.control && l.group === 1 && comp.includes((l.deviceAddress || '').toUpperCase()));
				return {
					address: a,
					role: (hasCtrl && hasResp) ? 'both' : hasCtrl ? 'controller' : 'responder',
					onLevel: info?.onLevel ?? 100,
					rampRate: info?.rampRate ?? 31
				};
			});
			const names = comp.map(a => devices[a]?.name || a);
			const loc = inferMemberLocation(comp);
			discovered.push({
				id: `3way-${comp.join('-')}`,
				kind: '3-way',
				suggestedName: `${names[0]} (3-Way)`,
				...loc,
				sourceLabel: 'Cross-linked switches (Group 1)',
				members
			});
		}
	}

	// 2. Discover shared external-hub scenes (Group > 1 where >= 2 managed devices respond to the same external hub/group)
	const extGroups = new Map<string, { hub: string; group: number; members: SceneMember[] }>();
	for (const [addr, dev] of Object.entries(devices)) {
		for (const l of (dev.links || [])) {
			if (!l.Type?.active || l.group <= 1 || l.Type?.control) continue;
			const hub = (l.deviceAddress || '').toUpperCase();
			if (!hub || hub === '00.00.00' || hub === plmAddr) continue;
			const key = `${hub}:${l.group}`;
			if (!extGroups.has(key)) extGroups.set(key, { hub, group: l.group, members: [] });
			const entry = extGroups.get(key)!;
			if (!entry.members.some(m => m.address === addr)) {
				entry.members.push({
					address: addr,
					role: 'responder',
					onLevel: typeof l.onLevel === 'number' ? Math.round((l.onLevel / 255) * 100) : 100,
					rampRate: typeof l.rampRate === 'number' ? l.rampRate : 31
				});
			}
		}
	}

	for (const [key, entry] of extGroups.entries()) {
		if (entry.members.length >= 2) {
			const extAddrKey = entry.members.map(m => m.address.toUpperCase()).sort().join(',');
			if (state.scenes[String(entry.group)] || existingMemberSets.has(extAddrKey)) continue;
			// If an existing 3-way cluster has the exact same member set (e.g. ISY994i 3-way scene = G1 cross-links + PLM scene group),
			// merge them into one card instead of showing a duplicate!
			const matching3Way = discovered.find(d =>
				d.kind === '3-way' &&
				d.members.map((m: any) => m.address).sort().join(',') === extAddrKey
			);
			if (matching3Way) {
				matching3Way.suggestedGroup = entry.group;
				matching3Way.sourceLabel = `3-Way cross-link + External Hub ${entry.hub} · Group ${entry.group}`;
				continue;
			}
			const loc = inferMemberLocation(entry.members.map(m => m.address));
			discovered.push({
				id: `ext-${key}`,
				kind: 'external-scene',
				suggestedGroup: entry.group,
				suggestedName: `Scene ${entry.group}`,
				...loc,
				sourceLabel: `External Hub ${entry.hub} · Group ${entry.group}`,
				members: entry.members
			});
		}
	}

	return discovered;
}

	// Scene discovery, CRUD, EEPROM link programming & trigger
	RED.httpAdmin.get('/insteon-manager/api/scenes/discover', (_req: Request, res: Response) => {
		res.json({
			nextGroup: store.getNextAvailableSceneGroup(),
			discovered: discoverAdoptableScenes(store)
		});
	});

	// Create hidden dummy scene(s) to control KeypadLinc secondary button backlights
	RED.httpAdmin.post('/insteon-manager/api/devices/:address/keypad-backlights', jsonBody, async (req: Request, res: Response) => {
		const address = req.params.address.toUpperCase();
		const devMeta = store.getState().devices[address];
		if (!devMeta) {
			res.status(404).json({ ok: false, error: `Device ${address} not found` });
			return;
		}

		const rawButtons: Array<{ button: number; label?: string }> = Array.isArray(req.body?.buttons)
			? req.body.buttons
			: (req.body?.button !== undefined ? [{ button: Number(req.body.button), label: req.body?.label }] : []);

		const buttons = rawButtons
			.map(b => ({ button: Number(b?.button), label: (b?.label || '').trim() }))
			.filter(b => Number.isInteger(b.button) && b.button >= 2 && b.button <= 8);

		if (buttons.length === 0) {
			res.status(400).json({ ok: false, error: 'Provide at least one valid keypad button (2..8)' });
			return;
		}

		try {
			const created = await runPlmJob(`Creating backlight scene(s) for ${address}...`, async () => {
				const plm = getActivePlm();
				const plmAddr = Utilities.toAddressString(plm.info.id);
				const addrBytes = Utilities.toAddressArray(address) as Byte[];
				const catByte = devMeta.cat ? (parseInt(devMeta.cat, 16) as Byte) : (0x01 as Byte);
				const subcatByte = devMeta.subcat ? (parseInt(devMeta.subcat, 16) as Byte) : (0x00 as Byte);
				const fwByte = devMeta.firmware ? (parseInt(devMeta.firmware, 16) as Byte) : (0x00 as Byte);
				const devName = (devMeta.name && devMeta.name !== address) ? devMeta.name : address;
				const areaObj = (store.getState().areas || []).find(a => a.id === devMeta.areaId);
				const areaName = (devMeta.areaName || areaObj?.name || '').trim();
				const room = (devMeta.room || '').trim();

				const results: any[] = [];
				for (const item of buttons) {
					const already = Object.values(store.getState().scenes || {}).find(sc =>
						sc.kind === 'keypad-backlight' &&
						(sc.keypadAddress || '').toUpperCase() === address &&
						Number(sc.keypadButton) === item.button
					);
					if (already) {
						results.push(already);
						continue;
					}

					const group = store.getNextAvailableSceneGroup();
					const btnLabel = item.label || `Button ${item.button}`;
					const sceneName = `${devName} · ${btnLabel} Backlight`;
					const member: SceneMember = {
						address,
						role: 'responder',
						onLevel: 100,
						rampRate: 31,
						button: item.button
					};

					await plm.manageAllLinkRecord(
						addrBytes,
						group as Byte,
						AllLinkRecordOperation.ModifyFirstControllerFoundOrAdd,
						AllLinkRecordType.Controller,
						[catByte, subcatByte, fwByte]
					);
					await writeDeviceLink(plm, address, plmAddr, group, false, 100, 31, item.button);

					const sc = store.upsertScene(group, sceneName, [member], {
						...(areaName ? { areaName } : {}),
						...(room ? { room } : {}),
						notes: `Dummy scene for ${devName} (${address}) ${btnLabel} LED backlight.`,
						allowDiscreteBrightness: false,
						hidden: true,
						kind: 'keypad-backlight',
						keypadAddress: address,
						keypadButton: item.button
					});
					results.push(sc);
				}

				await plm.syncLinks();
				if (activeModemNode) syncPlmSnapshotToStore(RED, activeModemNode);
				return results;
			});

			syncDeviceEeprom(RED, address).catch(() => {});
			broadcastEvent('state-updated', { reason: 'keypad-backlights-created', address });
			res.json({ ok: true, scenes: created });
		} catch (err: any) {
			res.status(500).json({ ok: false, error: err?.message || 'Failed to create keypad backlight scene' });
		}
	});

	RED.httpAdmin.post('/insteon-manager/api/scenes', jsonBody, async (req: Request, res: Response) => {
		const name = (req.body?.name || '').trim();
		const hasExplicitGroup = req.body?.group !== undefined && req.body?.group !== null && req.body?.group !== '';
		const explicitGroup = hasExplicitGroup ? parseInt(req.body.group, 10) : null;
		const members: SceneMember[] = Array.isArray(req.body?.members) ? req.body.members : [];
		const meta: {
			areaName?: string;
			room?: string;
			notes?: string;
			allowDiscreteBrightness?: boolean;
			hidden?: boolean;
			kind?: 'scene' | 'keypad-backlight';
			keypadAddress?: string;
			keypadButton?: number;
		} = {};
		if (req.body?.areaName !== undefined) meta.areaName = String(req.body.areaName).trim();
		if (req.body?.room !== undefined) meta.room = String(req.body.room).trim();
		if (req.body?.notes !== undefined) meta.notes = String(req.body.notes);
		if (req.body?.allowDiscreteBrightness !== undefined) meta.allowDiscreteBrightness = !!req.body.allowDiscreteBrightness;
		if (req.body?.hidden !== undefined) meta.hidden = !!req.body.hidden;
		if (req.body?.kind !== undefined) meta.kind = req.body.kind;
		if (req.body?.keypadAddress !== undefined) meta.keypadAddress = String(req.body.keypadAddress).toUpperCase();
		if (req.body?.keypadButton !== undefined) meta.keypadButton = Number(req.body.keypadButton);

		if (explicitGroup !== null && (isNaN(explicitGroup) || explicitGroup < 2 || explicitGroup > 254)) {
			res.status(400).json({ ok: false, error: 'Scene group must be between 2 and 254' });
			return;
		}
		if (members.length === 0) {
			res.status(400).json({ ok: false, error: 'Add at least one device to the scene' });
			return;
		}

		try {
			const { scene, touched } = await runPlmJob(`Creating scene "${name || 'New Scene'}"...`, async () => {
				const plm = getActivePlm();
				const plmAddr = Utilities.toAddressString(plm.info.id);
				// Allocate the scene group INSIDE the serialized PLM queue so concurrent scene creations never collide
				const stNow = store.getState();
				const isExplicitTaken = explicitGroup !== null && (
					!!stNow.scenes[String(explicitGroup)] ||
					(stNow.plm?.links || []).some(l => l.group === explicitGroup)
				);
				const targetGroup = (explicitGroup !== null && !isExplicitTaken)
					? explicitGroup
					: store.getNextAvailableSceneGroup();

				const touchedSet = new Set<string>();
				const writtenPlmAddrs: Byte[][] = [];

				try {
					for (const m of members) {
						const addr = m.address.toUpperCase();
						const addrBytes = Utilities.toAddressArray(addr) as Byte[];
						const devMeta = store.getState().devices[addr];
						const catByte = devMeta?.cat ? (parseInt(devMeta.cat, 16) as Byte) : (0x01 as Byte);
						const subcatByte = devMeta?.subcat ? (parseInt(devMeta.subcat, 16) as Byte) : (0x00 as Byte);
						const fwByte = devMeta?.firmware ? (parseInt(devMeta.firmware, 16) as Byte) : (0x00 as Byte);

						await plm.manageAllLinkRecord(
							addrBytes,
							targetGroup as Byte,
							AllLinkRecordOperation.ModifyFirstControllerFoundOrAdd,
							AllLinkRecordType.Controller,
							[catByte, subcatByte, fwByte]
						);
						writtenPlmAddrs.push(addrBytes);
						const effOnLevel = devMeta?.forceOnOff ? ((m.onLevel ?? 100) > 0 ? 100 : 0) : (m.onLevel ?? 100);
						const effRamp = devMeta?.forceOnOff ? 31 : (m.rampRate ?? 31);
						await writeDeviceLink(plm, addr, plmAddr, targetGroup, false, effOnLevel, effRamp, m.button || 1);
						touchedSet.add(addr);
					}

					const controllers = members.filter(m => m.role === 'controller' || m.role === 'both');
					const responders = members.filter(m => m.role === 'responder' || m.role === 'both');
					// Ensure every controller reports physical presses to the PLM (Device Controller -> PLM Responder)
					for (const ctrl of controllers) {
						const ctrlAddr = ctrl.address.toUpperCase();
						const ctrlBtn = ctrl.button || 1;
						const ctrlBytes = Utilities.toAddressArray(ctrlAddr) as Byte[];
						const ctrlMeta = store.getState().devices[ctrlAddr];
						const cCat = ctrlMeta?.cat ? (parseInt(ctrlMeta.cat, 16) as Byte) : (0x01 as Byte);
						const cSub = ctrlMeta?.subcat ? (parseInt(ctrlMeta.subcat, 16) as Byte) : (0x00 as Byte);
						const cFw = ctrlMeta?.firmware ? (parseInt(ctrlMeta.firmware, 16) as Byte) : (0x00 as Byte);
						await plm.manageAllLinkRecord(
							ctrlBytes,
							ctrlBtn as Byte,
							AllLinkRecordOperation.ModifyFirstResponderFoundOrAdd,
							AllLinkRecordType.Responder,
							[cCat, cSub, cFw]
						);
						await writeDeviceLink(plm, ctrlAddr, plmAddr, ctrlBtn, true, 100, 31, ctrlBtn);
						touchedSet.add(ctrlAddr);
					}
					for (const ctrl of controllers) {
						for (const resp of responders) {
							if (ctrl.address.toUpperCase() === resp.address.toUpperCase()) continue;
							const ctrlBtn = ctrl.button || 1;
							const respBtn = resp.button || 1;
							const respMeta = store.getState().devices[resp.address.toUpperCase()];
							const effRespOn = respMeta?.forceOnOff ? ((resp.onLevel ?? 100) > 0 ? 100 : 0) : (resp.onLevel ?? 100);
							const effRespRamp = respMeta?.forceOnOff ? 31 : (resp.rampRate ?? 31);
							await writeDeviceLink(plm, ctrl.address.toUpperCase(), resp.address.toUpperCase(), ctrlBtn, true, 100, 31, ctrlBtn);
							await writeDeviceLink(plm, resp.address.toUpperCase(), ctrl.address.toUpperCase(), ctrlBtn, false, effRespOn, effRespRamp, respBtn);
							touchedSet.add(ctrl.address.toUpperCase());
							touchedSet.add(resp.address.toUpperCase());
						}
					}
				} catch (writeErr) {
					// Roll back partially written PLM links so failed scene creation never leaves orphan "Scene N" entries
					for (const ab of writtenPlmAddrs) {
						try { await plm.deleteLink(ab, targetGroup as Byte, AllLinkRecordType.Controller); } catch {}
					}
					try {
						await plm.syncLinks();
						if (activeModemNode) syncPlmSnapshotToStore(RED, activeModemNode);
					} catch {}
					throw writeErr;
				}

				const sc = store.upsertScene(targetGroup, name || `Scene ${targetGroup}`, members, meta);
				await plm.syncLinks();
				if (activeModemNode) syncPlmSnapshotToStore(RED, activeModemNode);
				return { scene: sc, touched: touchedSet };
			});

			for (const a of touched) syncDeviceEeprom(RED, a).catch(() => {});

			broadcastEvent('state-updated', { reason: 'scene-created', group: scene.group });
			res.json({ ok: true, scene });
		} catch (err: any) {
			res.status(500).json({ ok: false, error: err?.message || 'Failed to create scene' });
		}
	});

	RED.httpAdmin.put('/insteon-manager/api/scenes/:group', jsonBody, async (req: Request, res: Response) => {
		const group = parseInt(req.params.group, 10);
		if (isNaN(group) || group < 2 || group > 254) {
			res.status(400).json({ ok: false, error: 'Invalid scene group' });
			return;
		}
		const existing = store.getState().scenes[String(group)];
		const name = (req.body?.name !== undefined ? String(req.body.name) : (existing?.name || `Scene ${group}`)).trim();
		const newMembers: SceneMember[] | undefined = Array.isArray(req.body?.members) ? req.body.members : undefined;
		const meta: { areaName?: string; room?: string; notes?: string; allowDiscreteBrightness?: boolean; hidden?: boolean } = {};
		if (req.body?.areaName !== undefined) meta.areaName = String(req.body.areaName).trim();
		if (req.body?.room !== undefined) meta.room = String(req.body.room).trim();
		if (req.body?.notes !== undefined) meta.notes = String(req.body.notes);
		if (req.body?.allowDiscreteBrightness !== undefined) meta.allowDiscreteBrightness = !!req.body.allowDiscreteBrightness;
		if (req.body?.hidden !== undefined) meta.hidden = !!req.body.hidden;

		if (!newMembers) {
			const scene = store.upsertScene(group, name, undefined, meta);
			broadcastEvent('state-updated', { reason: 'scene-updated', group });
			res.json({ ok: true, scene });
			return;
		}

		try {
			const { scene, touched } = await runPlmJob(`Updating scene ${group}...`, async () => {
				const plm = getActivePlm();
				const plmAddr = Utilities.toAddressString(plm.info.id);
				const prevLinks = (store.getState().plm?.links || []).filter(l => l.group === group);
				const oldMembers: SceneMember[] = existing?.members || [];
				const newAddrSet = new Set(newMembers.map(m => m.address.toUpperCase()));
				const newMemberKeys = new Set(newMembers.map(m => `${m.address.toUpperCase()}:${m.button || 1}`));
				const touchedSet = new Set<string>();

				for (const oldLink of prevLinks) {
					const oldAddr = oldLink.device.toUpperCase();
					if (!newAddrSet.has(oldAddr)) {
						await plm.deleteLink(oldAddr, group as Byte, oldLink.type as AllLinkRecordType);
						try { await deleteDeviceLinksForGroup(plm, oldAddr, plmAddr, group); touchedSet.add(oldAddr); } catch {}
					}
				}

				// Clean up stale PLM scene-group Responder links when a member's outlet/button channel changed
				for (const oldM of oldMembers) {
					const oldAddr = oldM.address.toUpperCase();
					const oldBtn = oldM.button || 1;
					if (newAddrSet.has(oldAddr) && !newMemberKeys.has(`${oldAddr}:${oldBtn}`)) {
						try {
							await deleteDeviceLinksForGroup(plm, oldAddr, plmAddr, group, { isController: false, data3: oldBtn });
							touchedSet.add(oldAddr);
						} catch {}
					}
				}

				// Clean up stale peer-to-peer cross-links when a member is removed or its role/button changed
				const controllers = newMembers.filter(m => m.role === 'controller' || m.role === 'both');
				const responders = newMembers.filter(m => m.role === 'responder' || m.role === 'both');
				const desiredCtrlLinks = new Set<string>();
				const desiredRespLinks = new Set<string>();
				for (const c of controllers) {
					for (const r of responders) {
						if (c.address.toUpperCase() === r.address.toUpperCase()) continue;
						const cBtn = c.button || 1;
						const rBtn = r.button || 1;
						desiredCtrlLinks.add(`${c.address.toUpperCase()}:${r.address.toUpperCase()}:${cBtn}`);
						desiredRespLinks.add(`${r.address.toUpperCase()}:${c.address.toUpperCase()}:${cBtn}:${rBtn}`);
					}
				}
				const oldControllers = oldMembers.filter(m => m.role === 'controller' || m.role === 'both');
				const oldResponders = oldMembers.filter(m => m.role === 'responder' || m.role === 'both');
				for (const oc of oldControllers) {
					for (const or of oldResponders) {
						const ocAddr = oc.address.toUpperCase();
						const orAddr = or.address.toUpperCase();
						if (ocAddr === orAddr) continue;
						const ocBtn = oc.button || 1;
						const orBtn = or.button || 1;
						if (!desiredCtrlLinks.has(`${ocAddr}:${orAddr}:${ocBtn}`)) {
							try {
								await deleteDeviceLinksForGroup(plm, ocAddr, orAddr, ocBtn, { isController: true });
								touchedSet.add(ocAddr);
							} catch {}
						}
						if (!desiredRespLinks.has(`${orAddr}:${ocAddr}:${ocBtn}:${orBtn}`)) {
							try {
								await deleteDeviceLinksForGroup(plm, orAddr, ocAddr, ocBtn, { isController: false, data3: orBtn });
								touchedSet.add(orAddr);
							} catch {}
						}
					}
				}

				for (const m of newMembers) {
					const addr = m.address.toUpperCase();
					const addrBytes = Utilities.toAddressArray(addr) as Byte[];
					const devMeta = store.getState().devices[addr];
					const catByte = devMeta?.cat ? (parseInt(devMeta.cat, 16) as Byte) : (0x01 as Byte);
					const subcatByte = devMeta?.subcat ? (parseInt(devMeta.subcat, 16) as Byte) : (0x00 as Byte);
					const fwByte = devMeta?.firmware ? (parseInt(devMeta.firmware, 16) as Byte) : (0x00 as Byte);

					await plm.manageAllLinkRecord(
						addrBytes,
						group as Byte,
						AllLinkRecordOperation.ModifyFirstControllerFoundOrAdd,
						AllLinkRecordType.Controller,
						[catByte, subcatByte, fwByte]
					);
					const effOnLevel = devMeta?.forceOnOff ? ((m.onLevel ?? 100) > 0 ? 100 : 0) : (m.onLevel ?? 100);
					const effRamp = devMeta?.forceOnOff ? 31 : (m.rampRate ?? 31);
					await writeDeviceLink(plm, addr, plmAddr, group, false, effOnLevel, effRamp, m.button || 1);
					touchedSet.add(addr);
				}

				// Ensure every controller reports physical presses to the PLM (Device Controller -> PLM Responder)
				for (const ctrl of controllers) {
					const ctrlAddr = ctrl.address.toUpperCase();
					const ctrlBtn = ctrl.button || 1;
					const ctrlBytes = Utilities.toAddressArray(ctrlAddr) as Byte[];
					const ctrlMeta = store.getState().devices[ctrlAddr];
					const cCat = ctrlMeta?.cat ? (parseInt(ctrlMeta.cat, 16) as Byte) : (0x01 as Byte);
					const cSub = ctrlMeta?.subcat ? (parseInt(ctrlMeta.subcat, 16) as Byte) : (0x00 as Byte);
					const cFw = ctrlMeta?.firmware ? (parseInt(ctrlMeta.firmware, 16) as Byte) : (0x00 as Byte);
					await plm.manageAllLinkRecord(
						ctrlBytes,
						ctrlBtn as Byte,
						AllLinkRecordOperation.ModifyFirstResponderFoundOrAdd,
						AllLinkRecordType.Responder,
						[cCat, cSub, cFw]
					);
					await writeDeviceLink(plm, ctrlAddr, plmAddr, ctrlBtn, true, 100, 31, ctrlBtn);
					touchedSet.add(ctrlAddr);
				}
				for (const ctrl of controllers) {
					for (const resp of responders) {
						if (ctrl.address.toUpperCase() === resp.address.toUpperCase()) continue;
						const ctrlBtn = ctrl.button || 1;
						const respBtn = resp.button || 1;
						const respMeta = store.getState().devices[resp.address.toUpperCase()];
						const effRespOn = respMeta?.forceOnOff ? ((resp.onLevel ?? 100) > 0 ? 100 : 0) : (resp.onLevel ?? 100);
						const effRespRamp = respMeta?.forceOnOff ? 31 : (resp.rampRate ?? 31);
						await writeDeviceLink(plm, ctrl.address.toUpperCase(), resp.address.toUpperCase(), ctrlBtn, true, 100, 31, ctrlBtn);
						await writeDeviceLink(plm, resp.address.toUpperCase(), ctrl.address.toUpperCase(), ctrlBtn, false, effRespOn, effRespRamp, respBtn);
						touchedSet.add(ctrl.address.toUpperCase());
						touchedSet.add(resp.address.toUpperCase());
					}
				}

				const sc = store.upsertScene(group, name, newMembers, meta);
				await plm.syncLinks();
				if (activeModemNode) syncPlmSnapshotToStore(RED, activeModemNode);
				return { scene: sc, touched: touchedSet };
			});

			for (const a of touched) syncDeviceEeprom(RED, a).catch(() => {});

			broadcastEvent('state-updated', { reason: 'scene-updated', group });
			res.json({ ok: true, scene });
		} catch (err: any) {
			res.status(500).json({ ok: false, error: err?.message || 'Failed to update scene' });
		}
	});

	RED.httpAdmin.delete('/insteon-manager/api/scenes/:group', async (req: Request, res: Response) => {
		const group = parseInt(req.params.group, 10);
		if (isNaN(group) || group < 2 || group > 254) {
			res.status(400).json({ ok: false, error: 'Invalid scene group' });
			return;
		}
		try {
			const { deletedLinks, touched } = await runPlmJob(`Deleting scene ${group}...`, async () => {
				const plm = getActivePlm();
				const plmAddr = Utilities.toAddressString(plm.info.id);
				const currentLinks = await plm.syncLinks();
				const matching = currentLinks.filter((l: any) => l.group === group);
				const touchedSet = new Set<string>();

				for (const l of matching) {
					const devAddr = Utilities.toAddressString(l.device).toUpperCase();
					await plm.deleteLink(l.device, l.group, l.type);
					// Only attempt remote EEPROM cleanup if the device isn't already known offline
					const devMeta = store.getState().devices[devAddr];
					if (devMeta?.online !== false) {
						try {
							await deleteDeviceLinksForGroup(plm, devAddr, plmAddr, group);
							touchedSet.add(devAddr);
						} catch {}
					}
				}

				store.deleteScene(group);
				await plm.syncLinks();
				if (activeModemNode) syncPlmSnapshotToStore(RED, activeModemNode);
				return { deletedLinks: matching.length, touched: touchedSet };
			});

			for (const a of touched) syncDeviceEeprom(RED, a).catch(() => {});

			broadcastEvent('state-updated', { reason: 'scene-deleted', group });
			res.json({ ok: true, deletedLinks });
		} catch (err: any) {
			res.status(500).json({ ok: false, error: err?.message || 'Failed to delete scene' });
		}
	});

	RED.httpAdmin.post('/insteon-manager/api/scenes/:group/command', jsonBody, async (req: Request, res: Response) => {
		const group = parseInt(req.params.group, 10) as Byte;
		if (isNaN(group) || group < 2 || group > 254) {
			res.status(400).json({ ok: false, error: 'Invalid scene group' });
			return;
		}
		const hasLevel = req.body?.level !== undefined && req.body?.level !== null && req.body?.level !== '';
		const rawLevel = hasLevel ? Number(req.body.level) : undefined;
		if (hasLevel && (rawLevel === undefined || !Number.isFinite(rawLevel))) {
			res.status(400).json({ ok: false, error: 'Invalid brightness level (expected 0-100)' });
			return;
		}
		const fast = !!req.body?.fast;
		const status = req.body?.status === 'off' ? 'off' : 'on';

		try {
			const result = await executeSceneCommand(RED, getActivePlm(), group, {
				status: hasLevel ? undefined : status,
				level: rawLevel,
				fast
			});
			res.json({ ok: true, group, ...result });
		} catch (err: any) {
			const statusCode = err?.statusCode || 500;
			res.status(statusCode).json({ ok: false, error: err?.message || 'Scene command failed' });
		}
	});

	// Area maps CRUD
	RED.httpAdmin.post('/insteon-manager/api/areas', jsonBody, (req: Request, res: Response) => {
		const area = store.addArea(req.body?.name || 'New Area', req.body?.imageDataUrl);
		broadcastEvent('state-updated', { reason: 'area-added' });
		res.json(area);
	});

	RED.httpAdmin.put('/insteon-manager/api/areas/:id', jsonBody, (req: Request, res: Response) => {
		const area = store.updateArea(req.params.id, {
			name: req.body?.name,
			imageDataUrl: req.body?.imageDataUrl
		});
		if (!area) {
			res.status(404).json({ ok: false, error: 'Area not found' });
			return;
		}
		broadcastEvent('state-updated', { reason: 'area-updated' });
		res.json(area);
	});

	RED.httpAdmin.delete('/insteon-manager/api/areas/:id', (req: Request, res: Response) => {
		const ok = store.deleteArea(req.params.id);
		if (!ok) {
			res.status(400).json({ ok: false, error: 'Cannot delete the last remaining area' });
			return;
		}
		broadcastEvent('state-updated', { reason: 'area-deleted' });
		res.json({ ok: true });
	});
}
