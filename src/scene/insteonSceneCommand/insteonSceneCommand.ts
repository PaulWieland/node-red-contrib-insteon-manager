import { NodeAPI as Red, NodeDef as NodeProperties } from 'node-red';
import { InsteonSceneConfigNode, SceneCommandNode } from '../../types/types';
import { Byte } from '../../plm/main';
import { executeSceneCommand, getActiveModemNode, getManagerStore, onActiveModemChange } from '../../manager/api';

interface SceneCommandNodeProps extends NodeProperties {
	scene: string;
	sceneName?: string;
}

function parseManagerSceneGroup(raw?: string): number | null {
	if (!raw) return null;
	const trimmed = String(raw).trim();
	const m = trimmed.match(/^(?:group:)?(\d+)$/i);
	if (!m) return null;
	const n = parseInt(m[1], 10);
	return (n >= 2 && n <= 254) ? n : null;
}

/* Exporting Node Function */
export = function(RED: Red){
	/* Registering node type and a constructor */
	RED.nodes.registerType('insteon-manager-scene-command', function(this: SceneCommandNode, props: SceneCommandNodeProps){
		/* Creating actual node */
		RED.nodes.createNode(this, props);

		// Clearing status
		this.status({});

		/* Checking if we don't have a scene */
		if(!props.scene){
			this.status({fill: 'red', shape: 'dot', text: 'No Scene Selected'});
			return;
		}

		const mgrGroup = parseManagerSceneGroup(props.scene);
		if (mgrGroup !== null) {
			// Insteon Manager scene group mode
			this.sceneGroup = mgrGroup;
			const updateStatus = () => {
				const modem = getActiveModemNode();
				if (modem?.plm?.connected) {
					this.status({ fill: 'green', shape: 'dot', text: `Group ${mgrGroup}` });
				} else {
					this.status({ fill: 'yellow', shape: 'ring', text: 'Waiting on PLM' });
				}
			};
			updateStatus();
			const unsub = onActiveModemChange(updateStatus);
			this.on('close', () => unsub());
		} else {
			/* Retrieve legacy config node */
			this.sceneConfigNode = RED.nodes.getNode(props.scene) as InsteonSceneConfigNode;

			/* Setting up PLM events */
			// @ts-ignore
			this.sceneConfigNode?.on('ready', p => onReady(this, p));
		}

		// Listening for msgs
		this.on('input', (msg) => {
			onInput(RED, msg, this).catch((err: any) => {
				// @ts-ignore
				this.error(`Scene command error: ${err?.message || err}`);
			});
		});
	});
};

//#region Event Functions

function onReady(node: SceneCommandNode, text: string){
	node.log('Ready');

	node.status({ fill: 'green', shape: 'dot', text });

	node.send({topic: 'ready', payload: text});
}

//#endregion

//#region Input Functions

async function onInput(RED: Red, msg: any, node: SceneCommandNode){

	// Grabbing PLM & Scene Group (Insteon Manager group mode OR legacy config node)
	const plm = node.sceneGroup !== undefined
		? getActiveModemNode()?.plm
		: node.sceneConfigNode?.PLMConfigNode?.plm;

	// Checking we have a modem
	if(plm === undefined || !plm.connected){
		node.status({ fill: 'red', shape: "dot", text: 'No Modem' });
		return;
	}

	// Grabbing scene to command
	const scene = (node.sceneGroup !== undefined ? node.sceneGroup : node.sceneConfigNode?.scene) as Byte;

	// Checking we have a scene
	if(scene === undefined){
		node.status({ fill: 'red', shape: "dot", text: 'No scene selected' });
		return;
	}

	const mgrScene = getManagerStore(RED).getState().scenes[String(scene)];
	const allowDiscreteOverride = node.sceneGroup !== undefined
		? (mgrScene?.allowDiscreteBrightness !== false && mgrScene?.kind !== 'keypad-backlight')
		: (node.sceneConfigNode?.allowDiscreteBrightness !== false);
	const fast: boolean = !!(msg?.payload?.fast ?? msg?.fast);

	// Extract optional discrete brightness level (0-100) from HomeKit or standard Node-RED payloads
	const rawLevel =
		typeof msg?.level === 'number' ? msg.level
		: typeof msg?.payload === 'number' ? msg.payload
		: typeof msg?.payload?.level === 'number' ? msg.payload.level
		: typeof msg?.payload?.brightness === 'number' ? msg.payload.brightness
		: typeof msg?.payload?.Brightness === 'number' ? msg.payload.Brightness
		: undefined;

	// Extract optional on/off status from HomeKit ({ On: boolean }), { status: 'on'|'off' }, or string payload
	let status: 'on' | 'off' | undefined;
	if (typeof msg?.payload?.status === 'string') {
		const s = msg.payload.status.trim().toLowerCase();
		if (s === 'on' || s === 'off') status = s;
	} else if (typeof msg?.payload?.On === 'boolean') {
		status = msg.payload.On ? 'on' : 'off';
	} else if (typeof msg?.payload === 'string') {
		const s = msg.payload.trim().toLowerCase();
		if (s === 'on' || s === 'off') status = s;
	}

	// Determining what action to take
	try{
		// If explicit Off is requested (e.g. HomeKit { On: false } or { status: 'off' }), run native scene Off
		if (status === 'off' && (rawLevel === undefined || rawLevel === 0)) {
			await executeSceneCommand(RED, plm, scene, { status: 'off', fast });
			node.status({ fill: 'green', shape: 'dot', text: 'Off' });
			return;
		}

		// If a discrete brightness level is provided, fan out to dimmable scene members (unless disabled)
		if (rawLevel !== undefined && Number.isFinite(rawLevel)) {
			const result = await executeSceneCommand(RED, plm, scene, {
				level: rawLevel,
				fast,
				allowDiscreteBrightnessOverride: allowDiscreteOverride
			});
			const label = result.mode === 'discrete'
				? `Dim ${result.level}% (${result.dimmed?.length || 0})`
				: result.status === 'off' ? 'Off' : 'On';
			node.status({ fill: 'green', shape: 'dot', text: label });
			return;
		}

		// Standard scene on/off broadcast
		if (status === 'on' || msg.topic === 'switch') {
			if (!status) {
				// @ts-ignore
				node.error('Payload or Status in incorrect format');
				return;
			}
			await executeSceneCommand(RED, plm, scene, { status, fast });
			node.status({ fill: 'green', shape: 'dot', text: status === 'on' ? 'On' : 'Off' });
		}
	}catch (e: any){
		node.status({ fill: 'red', shape: 'ring', text: 'Command failed' });
		// @ts-ignore
		node.error(`Scene command failed: ${e?.message || e}`);
	}
}

//#endregion