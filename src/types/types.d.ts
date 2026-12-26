/* External Types */
import { Node } from 'node-red';
import PLM, { InsteonDevice } from '../plm/main';
import { Byte } from 'insteon-packet-parser';

//#region Config Nodes

interface InsteonModemConfigNode extends Node {
	path: string;
	errored: boolean;
	plm?: PLM;
	address: string;
}

interface InsteonDeviceConfigNode extends Node {
	address: Byte[];
	PLMConfigNode?: InsteonModemConfigNode;
	device?: InsteonDevice;
	cache?: any;
	ready?: boolean;
}

interface InsteonSceneConfigNode extends Node {
	scene?: number;
	allowDiscreteBrightness?: boolean;
	PLMConfigNode?: InsteonModemConfigNode;
}

//#endregion

//#region Flow Nodes

interface ModemNode extends Node {
	PLMConfigNode: InsteonModemConfigNode;
}

interface DeviceSubscribeNode extends Node {
	deviceConfigNode?: InsteonDeviceConfigNode;
	deviceAddress?: string;
	selectedEvents: string[];
	subtype: string;
}

interface DeviceCommandNode extends Node {
	deviceConfigNode?: InsteonDeviceConfigNode;
	deviceAddress?: string;
	command: string;
	onLevel: Byte;
	onRamp: Byte;
}

interface SceneSubscribeNode extends Node {
	sceneConfigNode?: InsteonSceneConfigNode;
}

interface SceneCommandNode extends Node {
	sceneConfigNode?: InsteonSceneConfigNode;
	sceneGroup?: number;
}

//#endregion
