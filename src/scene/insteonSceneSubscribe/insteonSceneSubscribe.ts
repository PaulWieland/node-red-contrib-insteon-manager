import { NodeAPI as Red, NodeDef as NodeProperties } from 'node-red';
import { InsteonSceneConfigNode, SceneSubscribeNode } from '../../types/types';
import { getActiveModemNode, onActiveModemChange, onSceneStateChange, SceneStateEvent } from '../../manager/api';

interface SceneSubscribeNodeProps extends NodeProperties {
	scene: string;
	sceneName?: string;
	topic?: string;
	source?: '' | 'physical' | 'remote';
}

function parseManagerSceneGroup(raw?: string): number | null {
	if (!raw) return null;
	const trimmed = String(raw).trim();
	const m = trimmed.match(/^(?:group:)?(\d+)$/i);
	if (!m) return null;
	const n = parseInt(m[1], 10);
	return (n >= 2 && n <= 254) ? n : null;
}

export = function(RED: Red) {
	RED.nodes.registerType('insteon-manager-scene-subscribe', function(this: SceneSubscribeNode, props: SceneSubscribeNodeProps) {
		RED.nodes.createNode(this, props);
		this.status({});

		if (!props.scene) {
			this.status({ fill: 'red', shape: 'dot', text: 'No Scene Selected' });
			return;
		}

		let targetGroup = parseManagerSceneGroup(props.scene);
		if (targetGroup === null) {
			this.sceneConfigNode = RED.nodes.getNode(props.scene) as InsteonSceneConfigNode;
			if (this.sceneConfigNode?.scene !== undefined) {
				targetGroup = Number(this.sceneConfigNode.scene);
			}
		}

		if (targetGroup === null || isNaN(targetGroup)) {
			this.status({ fill: 'red', shape: 'dot', text: 'Invalid Scene' });
			return;
		}

		const sourceFilter = props.source || '';
		const groupNum = targetGroup;

		const updateConnStatus = () => {
			const modem = getActiveModemNode();
			if (modem?.plm?.connected) {
				this.status({ fill: 'green', shape: 'dot', text: `Group ${groupNum} · Listening` });
			} else {
				this.status({ fill: 'yellow', shape: 'ring', text: 'Waiting on PLM' });
			}
		};

		const onSceneEvent = (ev: SceneStateEvent) => {
			if (ev.group !== groupNum) return;
			if (sourceFilter && ev.source !== sourceFilter) return;

			const statusLabel = ev.topic === 'dim'
				? `Group ${groupNum} · ${ev.level}%`
				: `Group ${groupNum} · ${ev.status === 'on' ? 'On' : 'Off'}`;
			this.status({ fill: 'green', shape: 'dot', text: statusLabel });

			const area = (ev.areaName || '').trim();
			const room = (ev.room || '').trim();
			const customTopic = (props.topic || '').trim();
			const topic = customTopic || ([area, room, ev.sceneName].map(s => (s || '').trim()).filter(Boolean).join('.') || ev.sceneName);

			this.send({
				topic,
				payload: {
					status: ev.status,
					level: ev.level,
					On: ev.level > 0,
					Brightness: ev.level
				},
				category: 'scene',
				action: ev.topic,
				modifier: ev.fast ? 'fast' : null,
				source: ev.source,
				area,
				room,
				scene: ev.sceneName,
				group: ev.group,
				...(ev.triggerAddress ? { triggerAddress: ev.triggerAddress } : {}),
				...(ev.triggerButton ? { button: ev.triggerButton } : {}),
				timestamp: ev.timestamp
			});
		};

		updateConnStatus();
		const unsubModem = onActiveModemChange(updateConnStatus);
		const unsubScene = onSceneStateChange(onSceneEvent);

		this.on('close', (_removed: boolean, done: () => void) => {
			unsubModem();
			unsubScene();
			done();
		});
	});
};
