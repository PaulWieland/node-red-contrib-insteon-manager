import { NodeAPI as Red, NodeDef as NodeProperties } from 'node-red';
import { Byte, InsteonDevice, Utilities } from '../../plm/main';
import { InsteonDeviceConfigNode, DeviceCommandNode } from '../../types/types';
import { getActiveModemNode, getManagerStore, onActiveModemChange, runPlmJob } from '../../manager/api';

interface DeviceCommandNodeProps extends NodeProperties {
	device: string;
	deviceName?: string;
	command: string;
	onLevel: string;
}

/* Exporting Node Function */
export = function(RED: Red){
	/* Registering node type and a constructor */
	RED.nodes.registerType('insteon-manager-device-command', function(this: DeviceCommandNode, props: DeviceCommandNodeProps){
		/* Creating actual node */
		RED.nodes.createNode(this, props);

		// Clearing status
		this.status({});

		/* Checking if we don't have a device */
		if(!props.device){
			this.status({fill: 'red', shape: 'dot', text: 'No Device Selected'});
			return;
		}

		/* The command to be executed */
		this.command = props.command;

		/* The onLevel to use (only valid for dimmers and when the command is 'on') */
		const parsedLevel = parseInt(props.onLevel, 10);
		this.onLevel = Math.round((isNaN(parsedLevel) ? 100 : parsedLevel) / 100 * 255) as Byte;

		if (Utilities.validateAddress(props.device.trim().toUpperCase())) {
			// Insteon Manager device address mode
			this.deviceAddress = props.device.trim().toUpperCase();
			const updateStatus = () => {
				const modem = getActiveModemNode();
				if (modem?.plm?.connected) {
					this.status({ fill: 'green', shape: 'dot', text: 'Ready' });
				} else {
					this.status({ fill: 'yellow', shape: 'ring', text: 'Waiting on PLM' });
				}
			};
			updateStatus();
			const unsub = onActiveModemChange(updateStatus);
			this.on('close', () => unsub());
		} else {
			// Legacy insteon-manager-device-config node mode
			this.status({fill: 'red', shape: 'dot', text: 'Waiting on device config'});
			this.deviceConfigNode = RED.nodes.getNode(props.device) as InsteonDeviceConfigNode;

			if(this.deviceConfigNode?.ready){
				onReady(this, 'Listening');
			}else{
				// @ts-ignore
				this.deviceConfigNode?.on('ready', p => onReady(this, p));
			}
		}

		/* On input pass the message */
		this.on('input', (msg) => {
			onInput(RED, msg, this).catch((err: any) => {
				// @ts-ignore
				this.error(`Device command error: ${err?.message || err}`);
			});
		});
	});
};

//#region Event Functions

function onReady(node: DeviceCommandNode, text: string){
	node.log('Ready');
	node.status({ fill: 'green', shape: 'dot', text });
}

async function onInput(RED: Red, msg: any, node: DeviceCommandNode){
	let command = node.command === '' ? msg.payload : node.command;
	let level = Number.isInteger(msg.level) ? Math.round(Math.max(0, Math.min(100, msg.level)) / 100 * 255) as Byte : node.onLevel;

	// Direct Insteon Manager device address execution
	if (node.deviceAddress) {
		const plm = getActiveModemNode()?.plm;
		if (!plm || !plm.connected) {
			node.status({ fill: 'red', shape: 'dot', text: 'PLM disconnected' });
			// @ts-ignore
			node.error('PLM is not connected');
			return;
		}
		const addrBytes = Utilities.toAddressArray(node.deviceAddress) as Byte[];
		const store = getManagerStore(RED);
		const forceOnOff = !!store.getState().devices[node.deviceAddress]?.forceOnOff;
		const levelPct = forceOnOff ? (level > 0 ? 100 : 0) : Math.round((level / 255) * 100);
		try {
			await runPlmJob(`Flow command '${command}' to ${node.deviceAddress}...`, async () => {
				if (forceOnOff && ['dim-step-up', 'dim-step-down', 'dim-continuous-up', 'dim-continuous-down', 'dim-continuous-stop'].includes(command)) {
					throw new Error('Dimming is disabled for this device (On/Off Only mode)');
				}
				switch (command) {
					case 'on':
						await plm.sendStandardCommand(addrBytes, forceOnOff ? 0x12 : 0x11, forceOnOff ? 0xFF : level);
						store.upsertDevice(node.deviceAddress!, { online: true, level: levelPct, stateUpdatedAt: new Date().toISOString(), lastSeen: new Date().toISOString() });
						break;
					case 'off':
						await plm.sendStandardCommand(addrBytes, forceOnOff ? 0x14 : 0x13, 0x00);
						store.upsertDevice(node.deviceAddress!, { online: true, level: 0, stateUpdatedAt: new Date().toISOString(), lastSeen: new Date().toISOString() });
						break;
					case 'on-fast':
						await plm.sendStandardCommand(addrBytes, 0x12, forceOnOff ? 0xFF : level);
						store.upsertDevice(node.deviceAddress!, { online: true, level: levelPct, stateUpdatedAt: new Date().toISOString(), lastSeen: new Date().toISOString() });
						break;
					case 'off-fast':
						await plm.sendStandardCommand(addrBytes, 0x14, 0x00);
						store.upsertDevice(node.deviceAddress!, { online: true, level: 0, stateUpdatedAt: new Date().toISOString(), lastSeen: new Date().toISOString() });
						break;
					case 'instant':
						await plm.sendStandardCommand(addrBytes, forceOnOff ? (level > 0 ? 0x12 : 0x14) : 0x21, forceOnOff ? (level > 0 ? 0xFF : 0x00) : level);
						store.upsertDevice(node.deviceAddress!, { online: true, level: levelPct, stateUpdatedAt: new Date().toISOString(), lastSeen: new Date().toISOString() });
						break;
					case 'beep':                await plm.sendStandardCommand(addrBytes, 0x30, 0x00); break;
					case 'dim-step-up':         await plm.sendStandardCommand(addrBytes, 0x15, 0x00); break;
					case 'dim-step-down':       await plm.sendStandardCommand(addrBytes, 0x16, 0x00); break;
					case 'dim-continuous-up':   await plm.sendStandardCommand(addrBytes, 0x17, 0x01); break;
					case 'dim-continuous-down': await plm.sendStandardCommand(addrBytes, 0x17, 0x00); break;
					case 'dim-continuous-stop': await plm.sendStandardCommand(addrBytes, 0x18, 0x00); break;
					case 'outlet-top-on':       await plm.sendStandardCommand(addrBytes, 0x11, 0xFF); break;
					case 'outlet-top-off':      await plm.sendStandardCommand(addrBytes, 0x13, 0x00); break;
					case 'outlet-bottom-on': {
						const ext: Byte[] = new Array(13).fill(0x00) as Byte[];
						ext[0] = 0x02;
						ext.push(InsteonDevice.calulateChecksum(0x11, 0xFF, ext));
						await plm.sendExtendedCommand(addrBytes, 0x11, 0xFF, ext);
						break;
					}
					case 'outlet-bottom-off': {
						const ext: Byte[] = new Array(13).fill(0x00) as Byte[];
						ext[0] = 0x02;
						ext.push(InsteonDevice.calulateChecksum(0x13, 0x00, ext));
						await plm.sendExtendedCommand(addrBytes, 0x13, 0x00, ext);
						break;
					}
					default:
						throw new Error(`Unknown command: ${command}`);
				}
			});
			node.status({ fill: 'green', shape: 'dot', text: String(command) });
		} catch (e: any) {
			node.status({ fill: 'red', shape: 'ring', text: 'Command failed' });
			// @ts-ignore
			node.error(`Failed to execute '${command}': ${e?.message || e}`);
		}
		return;
	}

	// Legacy device config node execution
	let device = node.deviceConfigNode?.device as any;
	if(!device){
		node.status({ fill: 'red', shape: 'dot', text: 'Device not ready' });
		// @ts-ignore
		node.error('Device is not initialized or PLM is disconnected');
		return;
	}

	try{
		switch(command){
			case 'on':                  await device.LightOn(level); break;
			case 'off':                 await device.LightOff(); break;
			case 'on-fast':             await device.LightOnFast(level); break;
			case 'off-fast':            await device.LightOffFast(); break;
			case 'instant':             await device.InstantOnOff(level); break;
			case 'dim-step-up':         await device.BrightenOneStep(); break;
			case 'dim-step-down':       await device.DimOneStep(); break;
			case 'dim-continuous-up':   await device.BeginBrightening(); break;
			case 'dim-continuous-down': await device.BeginDimming(); break;
			case 'dim-continuous-stop': await device.StopChanging(); break;
			// @ts-ignore
			default: node.error(`Unknown command: ${command}`);
		}
	}catch (e: any){
		node.status({ fill: 'red', shape: 'ring', text: 'Command failed' });
		// @ts-ignore
		node.error(`Failed to execute '${command}': ${e?.message || e}`);
	}
}

//#endregion
