import fs from 'fs';
import path from 'path';

export interface AreaMap {
	id: string;
	name: string;
	imageFile?: string;
	imageUrl?: string;
	createdAt: string;
}

export interface ManagedDevice {
	address: string;
	name: string;
	areaName?: string;
	room?: string;
	role?: 'standalone' | 'load' | 'remote' | 'sensor';
	masterAddress?: string | null;
	areaId?: string | null;
	x?: number | null; // percentage 0..100 on area map
	y?: number | null; // percentage 0..100 on area map
	model?: string;
	description?: string;
	cat?: string;
	subcat?: string;
	firmware?: string;
	deviceClass?: string;
	online?: boolean | null;
	unlinked?: boolean;
	level?: number | null; // 0 = off, 1..100 = on / dim %
	stateUpdatedAt?: string | null;
	lastSeen?: string | null;
	lastSynced?: string | null;
	config?: any;
	extendedConfig?: any;
	links?: any[];
	notes?: string;
	keypadMode?: 6 | 8;
	forceOnOff?: boolean;
	outletState?: { top: boolean; bottom: boolean };
	sensorState?: boolean | null;
	lastHeartbeat?: string | null;
	batteryLow?: boolean;
	batteryUpdatedAt?: string | null;
	pendingWrites?: Array<{
		id: string;
		kind: 'settings';
		settings: Record<string, any>;
		queuedAt: string;
	}>;
}

export interface SceneMember {
	address: string;
	role: 'controller' | 'responder' | 'both';
	onLevel?: number;   // 0..100 %
	rampRate?: number;  // 0..31
	button?: number;    // KeypadLinc button/sub-group (1..8) stored in ALDB data3
}

export interface ManagedScene {
	group: number;
	name: string;
	areaName?: string;
	room?: string;
	notes?: string;
	allowDiscreteBrightness?: boolean;
	level?: number | null;
	stateUpdatedAt?: string | null;
	members?: SceneMember[];
	hidden?: boolean;
	kind?: 'scene' | 'keypad-backlight';
	keypadAddress?: string;
	keypadButton?: number;
}

export interface PlmSnapshot {
	nodeId?: string;
	path?: string;
	address?: string;
	firmware?: string;
	links: Array<{
		group: number;
		device: string;
		type: number; // 1 = Controller (PLM->Device), 0 = Responder (Device->PLM)
	}>;
	lastSynced?: string | null;
}

export interface ManagerState {
	version: number;
	areas: AreaMap[];
	devices: Record<string, ManagedDevice>;
	scenes: Record<string, ManagedScene>;
	plm: PlmSnapshot;
}

const DEFAULT_STATE: ManagerState = {
	version: 1,
	areas: [
		{
			id: 'area-main',
			name: 'Main Area',
			createdAt: new Date().toISOString()
		}
	],
	devices: {},
	scenes: {},
	plm: {
		links: [],
		lastSynced: null
	}
};

export class InsteonManagerStore {
	private storePath: string;
	private mapsDir: string;
	private state: ManagerState;

	constructor(userDir: string) {
		this.storePath = path.join(userDir, 'insteon-manager.json');
		this.mapsDir = path.join(userDir, 'insteon-manager-maps');
		this.state = this.load();
	}

	private load(): ManagerState {
		try {
			if (fs.existsSync(this.storePath)) {
				const raw = fs.readFileSync(this.storePath, 'utf-8');
				const parsed = JSON.parse(raw);
				const rawAreas = Array.isArray(parsed.areas) && parsed.areas.length > 0
					? parsed.areas
					: (Array.isArray(parsed.floors) && parsed.floors.length > 0 ? parsed.floors : DEFAULT_STATE.areas);
				const devices: Record<string, ManagedDevice> = {};
				for (const [k, v] of Object.entries<any>(parsed.devices || {})) {
					const dev = { ...v };
					if (dev.areaName === undefined && dev.floorName !== undefined) dev.areaName = dev.floorName;
					if (dev.areaId === undefined && dev.floorId !== undefined) dev.areaId = dev.floorId;
					delete dev.floorName;
					delete dev.floorId;
					devices[k] = dev;
				}
				const scenes: Record<string, ManagedScene> = {};
				for (const [k, v] of Object.entries<any>(parsed.scenes || {})) {
					const sc = { ...v };
					if (sc.areaName === undefined && sc.floorName !== undefined) sc.areaName = sc.floorName;
					delete sc.floorName;
					scenes[k] = sc;
				}
				return {
					version: parsed.version || 1,
					areas: rawAreas,
					devices,
					scenes,
					plm: parsed.plm || { links: [], lastSynced: null }
				};
			}
		} catch (err) {
			console.error('[insteon-manager] Failed to load store, starting fresh:', err);
		}
		return JSON.parse(JSON.stringify(DEFAULT_STATE));
	}

	public save(): void {
		try {
			const dir = path.dirname(this.storePath);
			if (!fs.existsSync(dir)) {
				fs.mkdirSync(dir, { recursive: true });
			}
			const tmpPath = `${this.storePath}.tmp`;
			fs.writeFileSync(tmpPath, JSON.stringify(this.state, null, 2), 'utf-8');
			fs.renameSync(tmpPath, this.storePath);
		} catch (err) {
			console.error('[insteon-manager] Failed to save store:', err);
		}
	}

	public getState(): ManagerState {
		return this.state;
	}

	public getMapsDir(): string {
		if (!fs.existsSync(this.mapsDir)) {
			fs.mkdirSync(this.mapsDir, { recursive: true });
		}
		return this.mapsDir;
	}

	public updatePlmSnapshot(snapshot: Partial<PlmSnapshot>): void {
		this.state.plm = {
			...this.state.plm,
			...snapshot,
			lastSynced: new Date().toISOString()
		};

		// Ensure every device referenced in PLM links has an entry in devices cache
		if (snapshot.links) {
			for (const link of snapshot.links) {
				const addr = link.device.toUpperCase();
				if (!this.state.devices[addr]) {
					this.state.devices[addr] = {
						address: addr,
						name: addr,
						areaId: null,
						x: null,
						y: null,
						online: null,
						lastSeen: null,
						lastSynced: null
					};
				}
				if (link.group > 1 && !this.state.scenes[String(link.group)]) {
					this.state.scenes[String(link.group)] = {
						group: link.group,
						name: `Scene ${link.group}`
					};
				}
			}
		}

		this.save();
	}

	public upsertDevice(address: string, patch: Partial<ManagedDevice>): ManagedDevice {
		const addr = address.toUpperCase();
		const existing = this.state.devices[addr] || {
			address: addr,
			name: addr,
			areaId: null,
			x: null,
			y: null,
			online: null,
			lastSeen: null,
			lastSynced: null
		};
		this.state.devices[addr] = {
			...existing,
			...patch,
			address: addr
		};
		this.save();
		return this.state.devices[addr];
	}

	public deleteDevice(address: string): void {
		const addr = address.toUpperCase();
		delete this.state.devices[addr];
		this.save();
	}

	public upsertScene(
		group: number,
		name: string,
		members?: SceneMember[],
		meta?: {
			areaName?: string;
			room?: string;
			notes?: string;
			allowDiscreteBrightness?: boolean;
			level?: number | null;
			stateUpdatedAt?: string | null;
			hidden?: boolean;
			kind?: 'scene' | 'keypad-backlight';
			keypadAddress?: string;
			keypadButton?: number;
		}
	): ManagedScene {
		const key = String(group);
		const existing = this.state.scenes[key];
		this.state.scenes[key] = {
			...existing,
			group,
			name: name.trim() || existing?.name || `Scene ${group}`,
			...(meta?.areaName !== undefined ? { areaName: meta.areaName } : {}),
			...(meta?.room !== undefined ? { room: meta.room } : {}),
			...(meta?.notes !== undefined ? { notes: meta.notes } : {}),
			...(meta?.allowDiscreteBrightness !== undefined ? { allowDiscreteBrightness: meta.allowDiscreteBrightness } : {}),
			...(meta?.level !== undefined ? { level: meta.level } : {}),
			...(meta?.stateUpdatedAt !== undefined ? { stateUpdatedAt: meta.stateUpdatedAt } : {}),
			...(meta?.hidden !== undefined ? { hidden: meta.hidden } : {}),
			...(meta?.kind !== undefined ? { kind: meta.kind } : {}),
			...(meta?.keypadAddress !== undefined ? { keypadAddress: meta.keypadAddress } : {}),
			...(meta?.keypadButton !== undefined ? { keypadButton: meta.keypadButton } : {}),
			members: members !== undefined ? members : (existing?.members || [])
		};
		this.save();
		return this.state.scenes[key];
	}

	public deleteScene(group: number): void {
		delete this.state.scenes[String(group)];
		this.save();
	}

	public getNextAvailableSceneGroup(): number {
		const used = new Set<number>();
		for (const l of (this.state.plm?.links || [])) used.add(l.group);
		for (const k of Object.keys(this.state.scenes || {})) used.add(Number(k));
		for (let g = 2; g <= 254; g++) {
			if (!used.has(g)) return g;
		}
		return 2;
	}

	public addArea(name: string, imageDataUrl?: string): AreaMap {
		const id = `area-${Date.now()}`;
		const area: AreaMap = {
			id,
			name: name.trim() || 'New Area',
			createdAt: new Date().toISOString()
		};

		if (imageDataUrl) {
			const savedFile = this.saveAreaImage(id, imageDataUrl);
			if (savedFile) {
				area.imageFile = savedFile;
				area.imageUrl = `insteon-manager/maps/${savedFile}`;
			}
		}

		this.state.areas.push(area);
		this.save();
		return area;
	}

	public updateArea(id: string, patch: { name?: string; imageDataUrl?: string }): AreaMap | null {
		const area = this.state.areas.find(a => a.id === id);
		if (!area) return null;

		if (patch.name !== undefined) {
			area.name = patch.name.trim() || area.name;
		}
		if (patch.imageDataUrl) {
			const savedFile = this.saveAreaImage(id, patch.imageDataUrl);
			if (savedFile) {
				area.imageFile = savedFile;
				area.imageUrl = `insteon-manager/maps/${savedFile}?t=${Date.now()}`;
			}
		}

		this.save();
		return area;
	}

	public deleteArea(id: string): boolean {
		if (this.state.areas.length <= 1) return false;
		const idx = this.state.areas.findIndex(a => a.id === id);
		if (idx === -1) return false;
		this.state.areas.splice(idx, 1);

		// Unplace devices that were on this area
		for (const dev of Object.values(this.state.devices)) {
			if (dev.areaId === id) {
				dev.areaId = null;
				dev.x = null;
				dev.y = null;
			}
		}

		this.save();
		return true;
	}

	private saveAreaImage(areaId: string, dataUrl: string): string | null {
		const match = dataUrl.match(/^data:image\/(png|jpeg|jpg|webp|svg\+xml|gif);base64,(.+)$/i);
		if (!match) return null;
		const extMap: Record<string, string> = {
			png: 'png',
			jpeg: 'jpg',
			jpg: 'jpg',
			webp: 'webp',
			'svg+xml': 'svg',
			gif: 'gif'
		};
		const ext = extMap[match[1].toLowerCase()] || 'png';
		const filename = `${areaId}.${ext}`;
		const filePath = path.join(this.getMapsDir(), filename);
		fs.writeFileSync(filePath, Buffer.from(match[2], 'base64'));
		return filename;
	}
}
