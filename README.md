# node-red-contrib-insteon-manager

Node-RED nodes and a web-based Manager UI for controlling and administering an Insteon home automation network through an Insteon PowerLinc Modem (PLM, e.g., 2413U / 2413S).

## Requirements

- Node.js `>= 18.0.0`
- Node-RED `>= 3.0.0`
- Serial or USB Insteon PowerLinc Modem (PLM)

## Installation

Install from the Node-RED Palette Manager by searching for `node-red-contrib-insteon-manager`, or install via npm in your Node-RED user directory (typically `~/.node-red`):

```bash
cd ~/.node-red
npm install node-red-contrib-insteon-manager
```

Restart Node-RED after installation.

## Insteon Manager UI

Once a modem configuration node is deployed, the Insteon Manager UI is served from your Node-RED admin endpoint at:

```text
http://<node-red-host>:<port>/insteon-manager
```

The Manager UI provides:

- Device inventory, discovery, linking/unlinking, and live status control
- ALDB (All-Link Database) inspection, deduplication, and device restore
- Scene creation, editing, discovery, and group control
- KeypadLinc button configuration and backlight control
- PLM link database synchronization and JSON backup/import
- Real-time event stream via Server-Sent Events (SSE)

### Manager UI Screenshots

**Devices View**

![Insteon Manager Devices View](https://raw.githubusercontent.com/PaulWieland/node-red-contrib-insteon-manager/main/docs/images/insteon-manager-devices.png)

**Scenes View**

![Insteon Manager Scenes View](https://raw.githubusercontent.com/PaulWieland/node-red-contrib-insteon-manager/main/docs/images/insteon-manager-scenes.png)

## Nodes

### Node-RED Palette and Flow Screenshots

**Insteon Palette and Live Flow**

![Node-RED Insteon Palette and Flow](https://raw.githubusercontent.com/PaulWieland/node-red-contrib-insteon-manager/main/docs/images/nodered-nodes.png)

**Node Configuration UI**

![Node-RED Insteon Node Configuration](https://raw.githubusercontent.com/PaulWieland/node-red-contrib-insteon-manager/main/docs/images/nodered-node-config.png)

### Configuration Nodes

- **Insteon Modem Config** (`insteon-manager-modem-config`): Configures the serial port connection to the Insteon PLM and initializes the Insteon Manager API/UI.
- **Insteon Device Config** (`insteon-manager-device-config`), **Dimmable Lighting Device Config**, and **Switched Lighting Device Config**: Device definitions for use with device command and subscribe nodes.
- **Insteon Scene Config** (`insteon-manager-scene-config`): Scene group configuration.

### Flow Nodes

- **Insteon PowerLinc Modem** (`insteon-power-linc-modem`): Direct low-level interface to the PLM for sending commands and receiving packets (`msg.topic` for command, `msg.device` for target address, `msg.payload` for parameters).
- **Insteon Device Command** (`insteon-manager-device-command`): Sends commands (on, off, dim, fast on/off, status, etc.) to an Insteon device.
- **Insteon Device Subscribe** (`insteon-manager-device-subscribe`): Emits messages when state changes or button events are received from an Insteon device.
- **Insteon Scene Command** (`insteon-manager-scene-command`): Sends group on/off/dim commands to an Insteon scene.
- **Insteon Scene Subscribe** (`insteon-manager-scene-subscribe`): Emits messages when a scene is triggered physically or remotely.

## Development

```bash
npm install
npm run build
```

## License

MIT. See [LICENSE](./LICENSE).
