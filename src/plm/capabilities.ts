export interface DeviceCapabilities {
	profile: string;
	label: string;
	controls: {
		onOff: boolean;
		dimmable: boolean;
		keypad?: boolean;
		defaultKeypadButtons?: 6 | 8;
		fanSpeed?: boolean;
		dualOutlet?: boolean;
		sensorInput?: boolean;
		batteryPowered?: boolean;
	};
	operatingFlags: string[];
	extendedProperties: string[];
	notes?: string;
}

function parseHexByte(v?: string | number | null): number | null {
	if (v === undefined || v === null || v === '') return null;
	if (typeof v === 'number') return Number.isFinite(v) ? v : null;
	const n = parseInt(v, 16);
	return Number.isNaN(n) ? null : n;
}

const KEYPAD_DIMMER_SUBCATS = new Set([0x05, 0x09, 0x0A, 0x0C, 0x1B, 0x1C, 0x29, 0x2F, 0x41, 0x42]);
const KEYPAD_DIMMER_8BTN_SUBCATS = new Set([0x05, 0x0C, 0x1C, 0x41]);
const PLUGIN_DIMMER_SUBCATS = new Set([0x00, 0x06, 0x07, 0x0E, 0x21, 0x22, 0x35, 0x38, 0x39]);
const KEYPAD_SWITCH_SUBCATS = new Set([0x0F, 0x1E, 0x20, 0x26, 0x2C]);
const PLUGIN_SWITCH_SUBCATS = new Set([0x06, 0x08, 0x09, 0x17, 0x2E, 0x37, 0x38]);
const MOTION_SENSOR_SUBCATS = new Set([0x01, 0x03, 0x04, 0x05, 0x16]);

export function getDeviceCapabilities(
	cat?: string | number | null,
	subcat?: string | number | null,
	description?: string | null
): DeviceCapabilities {
	const c = parseHexByte(cat);
	const s = parseHexByte(subcat);
	const desc = (description || '').toLowerCase();

	// Category 0x01: Dimmable Lighting Control
	if (c === 0x01) {
		if (s === 0x2E || desc.includes('fanlinc')) {
			return {
				profile: 'fanlinc',
				label: 'FanLinc (Light + 3-Speed Fan)',
				controls: { onOff: true, dimmable: true, fanSpeed: true },
				operatingFlags: ['programLock', 'LEDonTX', 'LEDDisabled'],
				extendedProperties: ['rampRate', 'onLevel'],
				notes: 'Group 1 controls the dimmable light; Group 2 controls the 3-speed fan motor.'
			};
		}
		if ((s !== null && KEYPAD_DIMMER_SUBCATS.has(s)) || desc.includes('keypad')) {
			const is8Btn = (s !== null && KEYPAD_DIMMER_8BTN_SUBCATS.has(s)) || /8-button|dwh8|2334-222/.test(desc);
			return {
				profile: 'keypad-dimmer',
				label: 'KeypadLinc Dimmer',
				controls: { onOff: true, dimmable: true, keypad: true, defaultKeypadButtons: is8Btn ? 8 : 6 },
				operatingFlags: ['programLock', 'LEDonTX', 'resumeDim', 'LEDDisabled', 'keyBeep', 'keypad8Button'],
				extendedProperties: ['rampRate', 'onLevel', 'ledBrightness'],
				notes: 'Local load settings apply to Button 1.'
			};
		}
		if ((s !== null && PLUGIN_DIMMER_SUBCATS.has(s)) || /lamplinc|micro|outlet/.test(desc)) {
			return {
				profile: 'plugin-dimmer',
				label: 'Plug-In / Micro Dimmer',
				controls: { onOff: true, dimmable: true },
				operatingFlags: ['programLock', 'LEDonTX', 'resumeDim', 'loadSense', 'LEDDisabled'],
				extendedProperties: ['rampRate', 'onLevel', 'ledBrightness']
			};
		}
		return {
			profile: 'inwall-dimmer',
			label: 'In-Wall Dimmer',
			controls: { onOff: true, dimmable: true },
			operatingFlags: ['programLock', 'LEDonTX', 'resumeDim', 'LEDDisabled'],
			extendedProperties: ['rampRate', 'onLevel', 'ledBrightness']
		};
	}

	// Category 0x02: Switched (On/Off) Lighting Control
	if (c === 0x02) {
		if (s === 0x39 || desc.includes('2663-222')) {
			return {
				profile: 'dual-outlet',
				label: 'Dual-Band On/Off Outlet',
				controls: { onOff: true, dimmable: false, dualOutlet: true },
				operatingFlags: ['programLock', 'LEDonTX', 'loadSense', 'LEDDisabled'],
				extendedProperties: [],
				notes: 'Group 1 = Top Outlet, Group 2 = Bottom Outlet. Relay only (no ramp rate or dimming).'
			};
		}
		if ((s !== null && KEYPAD_SWITCH_SUBCATS.has(s)) || desc.includes('keypad')) {
			const is8Btn = /8-button|swh8/.test(desc);
			return {
				profile: 'keypad-switch',
				label: 'KeypadLinc On/Off',
				controls: { onOff: true, dimmable: false, keypad: true, defaultKeypadButtons: is8Btn ? 8 : 6 },
				operatingFlags: ['programLock', 'LEDonTX', 'LEDDisabled', 'keyBeep', 'keypad8Button'],
				extendedProperties: ['ledBrightness']
			};
		}
		if ((s !== null && PLUGIN_SWITCH_SUBCATS.has(s)) || /outlet|module|appliancelinc|micro/.test(desc)) {
			return {
				profile: 'plugin-switch',
				label: 'Plug-In / Outlet On/Off',
				controls: { onOff: true, dimmable: false },
				operatingFlags: ['programLock', 'LEDonTX', 'loadSense', 'LEDDisabled'],
				extendedProperties: ['ledBrightness']
			};
		}
		return {
			profile: 'inwall-switch',
			label: 'In-Wall On/Off Switch',
			controls: { onOff: true, dimmable: false },
			operatingFlags: ['programLock', 'LEDonTX', 'LEDDisabled'],
			extendedProperties: ['ledBrightness']
		};
	}

	// Category 0x07: Sensors & Actuators (I/O Linc)
	if (c === 0x07) {
		return {
			profile: 'iolinc',
			label: 'I/O Linc Sensor & Relay',
			controls: { onOff: true, dimmable: false, sensorInput: true },
			operatingFlags: ['programLock', 'LEDonTX', 'triggerReversed', 'x10OnOff', 'relayFollowsSensor', 'relayMode'],
			extendedProperties: ['momentaryDuration']
		};
	}

	// Category 0x10: Security / Battery Sensors
	if (c === 0x10) {
		if ((s !== null && MOTION_SENSOR_SUBCATS.has(s)) || desc.includes('motion')) {
			return {
				profile: 'motion-sensor',
				label: 'Motion Sensor (Battery)',
				controls: { onOff: false, dimmable: false, batteryPowered: true },
				operatingFlags: ['occupancyMode', 'nightOnlyMode', 'onOnlyMode', 'motionLedEnabled'],
				extendedProperties: ['ledBrightness', 'motionCountdown', 'lightSensitivity'],
				notes: 'Battery-powered: hold Set button until LED blinks before syncing or writing EEPROM. Jumper 5 must be bridged for software settings.'
			};
		}
		return {
			profile: 'battery-sensor',
			label: 'Battery Sensor',
			controls: { onOff: false, dimmable: false, batteryPowered: true },
			operatingFlags: [],
			extendedProperties: [],
			notes: 'Battery-powered sensor: hold Set button until LED blinks before syncing.'
		};
	}

	// Default / Unscanned device
	return {
		profile: 'generic',
		label: 'Unidentified Device',
		controls: { onOff: true, dimmable: false },
		operatingFlags: [],
		extendedProperties: []
	};
}
