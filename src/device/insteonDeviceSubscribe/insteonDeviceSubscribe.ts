import logger from 'debug';
/* Configuring logging */
const debug = logger('node-red-contrib-insteon-manager:insteonDeviceSubscribe');

import { NodeAPI as Red, NodeDef as NodeProperties } from 'node-red';
import { MessageSubtype, Packet, PacketID, Utilities } from '../../plm/main';
import { DeviceSubscribeNode, InsteonDeviceConfigNode } from '../../types/types';
import { getActiveModemNode, getManagerStore, onActiveModemChange } from '../../manager/api';
import { getDeviceCapabilities } from '../../plm/capabilities';

interface DeviceSubscribeNodeProps extends NodeProperties {
	device: string;
	deviceName?: string;
	topic?: string;
	selectedEvents: any[];
	subtype: string;
}

interface DecodedInsteonEvent {
	eventKey: string;
	category: 'switch' | 'dim' | 'sensor';
	action: 'on' | 'off' | 'step' | 'continuous' | 'motion' | 'light' | 'battery' | 'heartbeat' | 'contact' | 'leak';
	modifier: 'fast' | 'instant' | 'up' | 'down' | 'stop' | 'detected' | 'timeout' | 'dusk' | 'dawn' | 'low' | 'ok' | 'open' | 'closed' | 'wet' | 'dry' | null;
	source: 'physical' | 'remote';
	button: number;
}

function formatTopic(area: string | undefined, room: string | undefined, name: string): string {
	return [area, room, name].map(s => (s || '').trim()).filter(Boolean).join('.') || name;
}

function decodeInsteonEvent(packet: any, devMeta?: any): DecodedInsteonEvent | null {
	if (!packet || packet.type !== PacketID.StandardMessageReceived) return null;
	const subtype = packet.Flags?.subtype;
	const isPhysical = subtype === MessageSubtype.GroupBroadcastMessage || subtype === 2;
	const isRemote = subtype === MessageSubtype.ACKofDirectMessage;
	if (!isPhysical && !isRemote) return null;
	const source: 'physical' | 'remote' = isPhysical ? 'physical' : 'remote';
	const button = subtype === MessageSubtype.GroupBroadcastMessage
		? (Array.isArray(packet.to) && typeof packet.to[2] === 'number' && packet.to[2] > 0 ? packet.to[2] : 1)
		: (subtype === 2 && typeof packet.cmd2 === 'number' && packet.cmd2 > 0 ? packet.cmd2 : 1);

	const caps = devMeta ? getDeviceCapabilities(devMeta.cat, devMeta.subcat, devMeta.description || devMeta.model) : null;
	if (caps?.controls?.batteryPowered && isPhysical) {
		const isLeak = (devMeta?.subcat && parseInt(devMeta.subcat, 16) === 0x08) || /leak/i.test(devMeta?.description || devMeta?.model || '');
		if (caps.profile === 'motion-sensor') {
			if (button === 1 && packet.cmd1 === 0x11) return { eventKey: 'sensor.motion.detected', category: 'sensor', action: 'motion',    modifier: 'detected', source, button };
			if (button === 1 && packet.cmd1 === 0x13) return { eventKey: 'sensor.motion.timeout',  category: 'sensor', action: 'motion',    modifier: 'timeout',  source, button };
			if (button === 2 && packet.cmd1 === 0x11) return { eventKey: 'sensor.dusk',            category: 'sensor', action: 'light',     modifier: 'dusk',     source, button };
			if (button === 2 && packet.cmd1 === 0x13) return { eventKey: 'sensor.dawn',            category: 'sensor', action: 'light',     modifier: 'dawn',     source, button };
			if (button === 3 && packet.cmd1 === 0x11) return { eventKey: 'sensor.battery.low',     category: 'sensor', action: 'battery',   modifier: 'low',      source, button };
			if (button === 4 && packet.cmd1 === 0x11) return { eventKey: 'sensor.heartbeat',       category: 'sensor', action: 'heartbeat', modifier: 'ok',       source, button };
			if (button === 4 && packet.cmd1 === 0x13) return { eventKey: 'sensor.battery.low',     category: 'sensor', action: 'battery',   modifier: 'low',      source, button };
		} else if (isLeak) {
			if (button === 1 && packet.cmd1 === 0x11) return { eventKey: 'sensor.leak.dry',        category: 'sensor', action: 'leak',      modifier: 'dry',      source, button };
			if (button === 2 && packet.cmd1 === 0x11) return { eventKey: 'sensor.leak.wet',        category: 'sensor', action: 'leak',      modifier: 'wet',      source, button };
			if (button === 4 && packet.cmd1 === 0x11) return { eventKey: 'sensor.heartbeat',       category: 'sensor', action: 'heartbeat', modifier: 'dry',      source, button };
			if (button === 4 && packet.cmd1 === 0x13) return { eventKey: 'sensor.heartbeat',       category: 'sensor', action: 'heartbeat', modifier: 'wet',      source, button };
		} else {
			if (button === 1 && packet.cmd1 === 0x11) return { eventKey: 'sensor.open',            category: 'sensor', action: 'contact',   modifier: 'open',     source, button };
			if (button === 1 && packet.cmd1 === 0x13) return { eventKey: 'sensor.closed',          category: 'sensor', action: 'contact',   modifier: 'closed',   source, button };
			if (button === 4 && packet.cmd1 === 0x11) return { eventKey: 'sensor.heartbeat',       category: 'sensor', action: 'heartbeat', modifier: 'ok',       source, button };
			if (button === 4 && packet.cmd1 === 0x13) return { eventKey: 'sensor.battery.low',     category: 'sensor', action: 'battery',   modifier: 'low',      source, button };
		}
	}

	switch (packet.cmd1) {
		case 0x11: return { eventKey: 'switch.on',           category: 'switch', action: 'on',         modifier: null,      source, button };
		case 0x13: return { eventKey: 'switch.off',          category: 'switch', action: 'off',        modifier: null,      source, button };
		case 0x12: return { eventKey: 'switch.on.fast',      category: 'switch', action: 'on',         modifier: 'fast',    source, button };
		case 0x14: return { eventKey: 'switch.off.fast',     category: 'switch', action: 'off',        modifier: 'fast',    source, button };
		case 0x15: return { eventKey: 'dim.step.up',         category: 'dim',    action: 'step',       modifier: 'up',      source, button };
		case 0x16: return { eventKey: 'dim.step.down',       category: 'dim',    action: 'step',       modifier: 'down',    source, button };
		case 0x17:
			if (packet.cmd2 === 0x00) return { eventKey: 'dim.continuous.down', category: 'dim', action: 'continuous', modifier: 'down', source, button };
			if (packet.cmd2 === 0x01) return { eventKey: 'dim.continuous.up',   category: 'dim', action: 'continuous', modifier: 'up',   source, button };
			return null;
		case 0x18: return { eventKey: 'dim.continuous.stop', category: 'dim',    action: 'continuous', modifier: 'stop',    source, button };
		case 0x21: return { eventKey: 'switch.on.instant',   category: 'switch', action: 'on',         modifier: 'instant', source, button };
		default: return null;
	}
}

/* Exporting Node Function */
export = function(RED: Red){
	/* Fired on every deploy */
	/* Registering node type and a constructor */
	RED.nodes.registerType('insteon-manager-device-subscribe', function(this: DeviceSubscribeNode, props: DeviceSubscribeNodeProps){
		/* Creating actual node */
		RED.nodes.createNode(this, props);

		// Clearing status
		this.status({});

		/* Checking if we don't have a device */
		if(!props.device){
			this.status({fill: 'red', shape: 'dot', text: 'No Device Selected'});
			return;
		}

		/* All, Physical or Remote commands */
		this.subtype = props.subtype || '';

		/* Which events to fire on */
		this.selectedEvents = Array.isArray(props.selectedEvents) ? props.selectedEvents : [];

		if (Utilities.validateAddress(props.device.trim().toUpperCase())) {
			// Insteon Manager device address mode
			const targetAddr = props.device.trim().toUpperCase();
			this.deviceAddress = targetAddr;
			let attachedPlm: any = null;
			let lastDedupeKey = '';
			let lastDedupeMs = 0;

			const onPlmPacket = (packet: any) => {
				if (!packet || !Array.isArray(packet.from) || packet.from.length !== 3) return;
				const fromAddr = Utilities.toAddressString(packet.from).toUpperCase();
				if (fromAddr !== targetAddr) return;

				const selected = Array.isArray(this.selectedEvents) ? this.selectedEvents : [];
				const st = getManagerStore(RED).getState();
				const devMeta: any = st.devices[targetAddr];
				const devName = devMeta?.name || props.deviceName || targetAddr;
				const areaObj = (st.areas || []).find((a: any) => a.id === devMeta?.areaId);
				const areaName = (devMeta?.areaName || devMeta?.floorName || areaObj?.name || '').trim();
				const room = (devMeta?.room || '').trim();
				const customTopic = (props.topic || '').trim();
				const topic = customTopic || formatTopic(areaName, room, devName);

				// Raw packet subscription
				if (selected.some((e: any) => e.event === 'p')) {
					this.send({
						topic,
						payload: packet,
						category: 'raw',
						action: 'packet',
						modifier: null,
						source: 'raw',
						area: areaName,
						room,
						device: devName,
						address: targetAddr,
						packet
					});
				}

				const decoded = decodeInsteonEvent(packet, devMeta);
				if (!decoded) return;
				if (this.subtype !== '' && this.subtype !== decoded.source) return;

				// If no specific event checkboxes were selected, emit all decoded events
				const matchesFilter = selected.length === 0 || selected.some((e: any) => e.event === decoded.eventKey);
				if (!matchesFilter) return;

				// Deduplicate Broadcast + ALL-Link Cleanup pairs from the same physical press
				if (decoded.source === 'physical') {
					const nowMs = Date.now();
					const dedupeKey = `${decoded.eventKey}:${decoded.button}:${packet.cmd1}`;
					if (dedupeKey === lastDedupeKey && (nowMs - lastDedupeMs) < 1500) return;
					lastDedupeKey = dedupeKey;
					lastDedupeMs = nowMs;
				}

				let payload: any;
				if (decoded.category === 'sensor') {
					const battV = typeof devMeta?.extendedConfig?.batteryVoltage === 'number'
						? devMeta.extendedConfig.batteryVoltage
						: (Array.isArray(devMeta?.extendedConfig?.extendedData) && devMeta.extendedConfig.extendedData[11] > 0
							? Number((devMeta.extendedConfig.extendedData[11] / 10).toFixed(1))
							: undefined);
					const isLow = decoded.eventKey === 'sensor.battery.low' ? true : (typeof devMeta?.batteryLow === 'boolean' ? devMeta.batteryLow : undefined);
					payload = {
						event: decoded.eventKey,
						status: decoded.modifier || decoded.action,
						...(decoded.action === 'motion' ? { motion: decoded.modifier === 'detected' } : {}),
						...(decoded.action === 'contact' ? { open: decoded.modifier === 'open' } : {}),
						...(decoded.action === 'leak' ? { wet: decoded.modifier === 'wet' } : {}),
						...(decoded.action === 'light' ? { dark: decoded.modifier === 'dusk' } : {}),
						...(isLow !== undefined ? { batteryLow: isLow } : {}),
						...(battV !== undefined ? { batteryVoltage: battV } : {})
					};
				} else {
					const level = (packet.cmd1 === 0x13 || packet.cmd1 === 0x14)
						? 0
						: (decoded.source === 'remote' && typeof packet.cmd2 === 'number')
							? Math.round((packet.cmd2 / 255) * 100)
							: (packet.cmd1 === 0x11 || packet.cmd1 === 0x12)
								? (typeof devMeta?.extendedConfig?.onLevel === 'number' ? Math.round((devMeta.extendedConfig.onLevel / 255) * 100) : 100)
								: (typeof devMeta?.level === 'number' ? devMeta.level : undefined);

					const status = decoded.action === 'off' ? 'off' : decoded.action === 'on' ? 'on' : (level && level > 0 ? 'on' : 'off');
					payload = {
						status,
						...(level !== undefined ? { level, On: level > 0, Brightness: level } : { On: status === 'on' })
					};
				}

				this.send({
					topic,
					payload,
					category: decoded.category,
					action: decoded.action,
					modifier: decoded.modifier,
					source: decoded.source,
					button: decoded.button,
					area: areaName,
					room,
					device: devName,
					address: targetAddr,
					packet
				});
			};

			const detach = () => {
				if (attachedPlm) {
					attachedPlm.removeListener('packet', onPlmPacket);
					attachedPlm = null;
				}
			};

			const attach = () => {
				detach();
				const modem = getActiveModemNode();
				if (modem?.plm?.connected) {
					attachedPlm = modem.plm;
					attachedPlm.on('packet', onPlmPacket);
					this.status({ fill: 'green', shape: 'dot', text: 'Listening' });
				} else {
					this.status({ fill: 'yellow', shape: 'ring', text: 'Waiting on PLM' });
				}
			};

			attach();
			const unsub = onActiveModemChange(attach);
			this.on('close', (_removed: boolean, done: () => void) => {
				unsub();
				detach();
				done();
			});
			return;
		}

		// Legacy insteon-manager-device-config node mode
		this.status({fill: 'red', shape: 'dot', text: 'Waiting on device config'});

		/* Retrieve the device config node */
		this.deviceConfigNode = RED.nodes.getNode(props.device) as InsteonDeviceConfigNode;

		/* If the device config node is already ready (meaning it's 'ready' event already fired before this subscribe node was created) */
		if(this.deviceConfigNode?.ready){
			onReady(this,'Listening');
		}else{
			/* Wait and listen for the device to be ready */
			// @ts-ignore
			this.deviceConfigNode?.on('ready', p => onReady(this, p));
		}

	});
};

//#region Event Functions

function onReady(node: DeviceSubscribeNode, text: string){
	node.log(`Ready`);

	node.status({ fill: 'green', shape: 'dot', text });

	/* this node shouldn't output anything unless the user selected it from the GUI. Maybe add a 'ready' checkbox to the GUI? But what purpose would it serve... */
	// node.send({ topic: 'ready', payload: text });

	// Adding event listener
	node.deviceConfigNode?.device?.on(['**'], onPacket);

	// remove the event when the node is closed
	node.on('close', function(removed: boolean, done: () => void){
		// Remove event listeners
		node.deviceConfigNode?.device?.removeListener(['**'], onPacket);
		debug(`onClose removed listeners`);
		done();
	});

	function onPacket(this: any, packet: Packet.Packet){
		const event = this.event;
		const type = this.event.pop(); // The remote/physical type is always the last part of the event
		
		/* Determine whether to send based on if the event type (all/physical/remote) matches what the user subscribed to */
		if(node.subtype !== "" && node.subtype !== type) return;
		
		/* now filter based on the specific event types that were selected by the user
		 * the GUI has switched.on.fast, so we join the event array by dots and compare the strings
		 */
		
		if(node.selectedEvents.filter((e: any) => e.event === event.join('.')).length === 1){
			event.push(type); // put the type back on the event array
			node.send({
				topic: event.join('.'),
				payload: 'device level tbd',
				address: node.deviceConfigNode?.address,
				device: node.deviceConfigNode?.name,
				event,
				packet,
			});
		}
	}
}

//#endregion
