# @paulwieland/node-red-insteon-manager

Node-RED nodes and a web-based Manager UI for controlling and administering an Insteon home automation network through an Insteon PowerLinc Modem (PLM, e.g., 2413U / 2413S).

## Requirements

- Node.js `>= 18.0.0`
- Node-RED `>= 3.0.0`
- Serial or USB Insteon PowerLinc Modem (PLM)

## Installation

Install from the Node-RED Palette Manager by searching for `@paulwieland/node-red-insteon-manager`, or install via npm in your Node-RED user directory (typically `~/.node-red`):

```bash
cd ~/.node-red
npm install @paulwieland/node-red-insteon-manager
```

Restart Node-RED after installation.

## Getting Started

1. **Connect your Insteon PLM** (2413U USB or 2413S serial) to the host running Node-RED.
   - On Linux, find the stable device path with `ls -l /dev/serial/by-id/` (preferred over `/dev/ttyUSB0`, which can change across reboots).
   - Ensure the Node-RED user has serial port permissions (`sudo usermod -aG dialout $USER`, then log out and back in).
2. **Add and configure the PLM in Node-RED:**
   - Drag any Insteon node (for example, `insteon-manager-device-command`) onto a flow and double-click it.
   - Next to **Modem**, click the pencil icon to add a new **Insteon Modem Config** node.
   - Select or enter your PLM serial port path, save the config node, and click **Deploy**.
   - Confirm the node status shows connected and synced with your PLM address.
3. **Open the Insteon Manager UI:**
   - Navigate to `http://<node-red-host>:1880/insteon-manager`.
4. **Add devices and scenes:**
   - Click **Link via Set Button** to put the PLM into linking mode and hold the Set button on each device (device info and EEPROM links sync automatically when you exit linking mode), or click **Add by ID** to link a device by its 6-character Insteon address.
   - Create or adopt scenes under the **Scenes** tab, then use the Device/Scene Command and Subscribe nodes in your Node-RED flows.

## Docker Setup

To run Node-RED with `@paulwieland/node-red-insteon-manager` in Docker, pass the PLM serial device into the container and mount a persistent `/data` volume.

1. Find your PLM device path on the Docker host:

```bash
ls -l /dev/serial/by-id/
```

2. Create a `docker-compose.yml`:

```yaml
services:
  node-red:
    image: nodered/node-red:latest
    container_name: node-red
    restart: unless-stopped
    ports:
      - "1880:1880"
    volumes:
      - node-red-data:/data
    devices:
      # Replace with your host path from /dev/serial/by-id/ (or /dev/ttyUSB0)
      - /dev/serial/by-id/usb-FTDI_FT232R_USB_UART_XXXXXXXX-if00-port0:/dev/ttyUSB0
    group_add:
      - dialout

volumes:
  node-red-data:
```

> **Note:** On some Linux hosts the `dialout` group GID inside the container differs from the host. If Node-RED logs a permission error opening `/dev/ttyUSB0`, replace `dialout` in `group_add` with the numeric GID from `stat -c '%g' /dev/ttyUSB0` on the host.

3. Start the container:

```bash
docker compose up -d
```

4. Install the package either from the Node-RED Palette Manager (`@paulwieland/node-red-insteon-manager`) or via `docker exec`:

```bash
docker exec -it node-red npm install --prefix /data @paulwieland/node-red-insteon-manager
docker restart node-red
```

5. Open `http://<docker-host>:1880`, add an Insteon node, configure the **Insteon Modem Config** with `/dev/ttyUSB0`, click **Deploy**, and open `http://<docker-host>:1880/insteon-manager`.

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

### Flow Nodes

- **Insteon PowerLinc Modem** (`insteon-manager-plm`): Direct low-level interface to the PLM for sending commands and receiving packets (`msg.topic` for command, `msg.device` for target address, `msg.payload` for parameters).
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
