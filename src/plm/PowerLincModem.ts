//#region Libraries
import logger from 'debug';
import { EventEmitter2 } from 'eventemitter2';
import { SerialPort } from 'serialport';
import { queue, AsyncQueue, AsyncResultCallback } from 'async';
import { InsteonParser, Packet } from 'insteon-packet-parser';
import { toHex, toAddressString } from './utils';
import deviceDB from './deviceDB.json';
import { Device } from './typings/Device';

const delay = (ms: number) => new Promise<void>(resolve => setTimeout(resolve, ms));

/* Generic Insteon Device */
import InsteonDevice, { DeviceOptions, DeviceInfo } from './devices/InsteonDevice';

/* Interfaces and Types */
import { PacketID, Byte, AllLinkRecordOperation, AllLinkRecordType, AnyPacket, MessageSubtype } from 'insteon-packet-parser';
import { Utilities } from './main';

//#endregion

//#region Configuring Logging
const debug = logger('insteon-plm:powerLincModem');
//#endregion

//#region Interfaces
export interface ModemOptions {
	debug?: boolean;
	syncInfo?: boolean;
	syncConfig?: boolean;
	syncLinks?: boolean;
}

export interface ModemInfo{
	id: Byte[];
	devcat: Byte;
	subcat: Byte;
	firmware: Byte;
}

export interface FoundModemDevice{
	port: string;
	id?: Byte[];
	info?: ModemInfo;
	error?: string;
}

export interface ModemConfig{
	autoLinking: boolean;
	monitorMode: boolean;
	autoLED: boolean;
	deadman: boolean;
}

export interface ModemLink {
	group: Byte;
	device: Byte[];
	type: AllLinkRecordType;
	linkData: Byte[];
}

interface QueueTaskData extends Buffer {
}
//#endregion

//#region PLM Class
export default class PowerLincModem extends EventEmitter2 {
	//#region Private Variables

	/* Internal Variables */
	private requestQueue: AsyncQueue<QueueTaskData>;
	private _queueCommand: (command: QueueTaskData) => Promise<Packet.Packet>;

	/* Linking */
	private _links: ModemLink[] = [];

	/* Internal Data holder */
	private _info: ModemInfo = {
		id: [0x00,0x00,0x00],
		devcat: 0x00,
		subcat: 0x00,
		firmware: 0x00
	};
	private _config: ModemConfig = {
		autoLinking: false,
		autoLED: false,
		deadman: false,
		monitorMode: false
	};

	/* Serial Port Options */
	private port: SerialPort;
	private parser: InsteonParser;

	/* Debug */
	private options?: ModemOptions;

	//#endregion

	//#region Public Variables

	public connected = false;

	//#endregion

	//#region Constuctor

	constructor(portPath: string, options?: ModemOptions){
		/* Constructing super class */
		super({ wildcard: true, delimiter: '::' });

		/* Saving options */
		if(options){
			this.options = options;

			if(this.options.debug)
				debug.enabled = this.options.debug;
		}

		/* Opening serial port */
		this.port = new SerialPort({
			path: portPath,
			lock: false,
			baudRate: 19200,
			dataBits: 8,
			stopBits: 1,
			parity: 'none'
		});

		/* Creating new parser */
		this.parser = new InsteonParser({ debug: false, objectMode: true });

		/* Porting serial port to parser */
		this.port.pipe(this.parser);

		/* Waiting for serial port to open */
		this.port.on('open', _ => this.handlePortOpen(options));
		this.port.on('error', this.handlePortError);
		this.port.on('close', this.handlePortClose);

		/* On Packet */
		this.parser.on('data', this.handlePacket);

		/* Setting up request queue */
		this.requestQueue = queue(this.processQueue, 1);
		this._queueCommand = (command: QueueTaskData) => new Promise<Packet.Packet>((resolve, reject) => {
			this.requestQueue.push(command, (err?: Error | null, res?: Packet.Packet) => {
				if(err) reject(err);
				else resolve(res as Packet.Packet);
			});
		});
	}

	//#endregion

	//#region Modem Metadata

	get info(){ return this._info; }

	get config(){ return this._config; }

	get links(){ return this._links; }

	get groups(){

		let groups = [...Array(255).keys()].map(i => [] as ModemLink[]);

		return this._links.filter(r => r.type === AllLinkRecordType.Controller)
		                  .reduce((arr, v, i) => {
		                  	arr[v.group].push(v);

		                  	return arr;
		                  }, groups);

	}

	get reponders(){
		return this._links.filter(r => r.type === AllLinkRecordType.Responder);
	}

	//#endregion

	//#region Utility Methods

	public async deleteLink(deviceID: string | Byte[], groupID: Byte, type: AllLinkRecordType){
		/* Parsing out device ID */
		if(typeof deviceID === 'string' ){
			deviceID = deviceID.split('.').map((byte)=> parseInt(byte, 16) as Byte);
		}

		/* Deleting link from modem (try standard active flags 0xE2/0xA2 first, then 0x00 wildcard fallback) */
		let status = await this.manageAllLinkRecord(deviceID, groupID, AllLinkRecordOperation.DeleteFirstFound, type, [0x00, 0x00, 0x00]);
		if(!status){
			status = await this.manageAllLinkRecord(deviceID, groupID, AllLinkRecordOperation.DeleteFirstFound, type, [0x00, 0x00, 0x00], 0x00);
		}

		/* Resyncing links if successful */
		status? await this.syncLinks() : null;

		/* Returning if delete was success or not */
		return status;
	}

	public async addLink(deviceID: string | Byte[], groupID: Byte, type: AllLinkRecordType){
		/* Parsing out device ID */
		if(typeof deviceID === 'string' ){
			deviceID = deviceID.split('.').map((byte)=> parseInt(byte, 16) as Byte);
		}

		// Putting the modem into linking mode
		this.startLinking(type, groupID);

		// Put the device into linking mode
		// InsteonDevice.startRemoteLinking(this, deviceID);
	}

	//#endregion

	//#region Modem Info

	public async getInfo(){
		/* Allocating command buffer */
		const command = PacketID.GetIMInfo;
		const commandBuffer = Buffer.alloc(2);

		/* Creating command */
		commandBuffer.writeUInt8(0x02, 0);
		commandBuffer.writeUInt8(command, 1);

		/* Sending command */
		const p = await this.queueCommand(commandBuffer) as Packet.GetIMInfo;

		return p;
	}

	public async getConfig(){
		/* Allocating command buffer */
		const command = PacketID.GetIMConfiguration;
		const commandBuffer = Buffer.alloc(2);

		/* Creating command */
		commandBuffer.writeUInt8(0x02, 0);
		commandBuffer.writeUInt8(command, 1);

		/* Sending command */
		const p = await this.queueCommand(commandBuffer) as Packet.GetIMConfiguration;

		return p;
	}

	public async getAllLinks(): Promise<ModemLink[]>{

		let links: ModemLink[] = [];

		/* Getting first record */
		let record = await this.getFirstAllLinkRecord();

		/* Checking if first record exists */
		if(record !== null){

			let link: ModemLink = {
				group: record.allLinkGroup,
				device: record.from,
				type: record.Flags.recordType,
				linkData: record.linkData
			};

			/* Adding record to group */
			links.push(link);
		}

		/* While there are more records get them */
		while(record !== null){
			record = await this.getNextAllLinkRecord();

			/* Checking if retrieved record exists */
			if(record !== null){

				let link: ModemLink = {
					group: record.allLinkGroup,
					device: record.from,
					type: record.Flags.recordType,
					linkData: record.linkData
				};

				/* Adding record to group */
				links.push(link);
			}
		}

		return links;
	}

	//#endregion

	//#region Modem Sync

	public async syncInfo(){
		const info = await this.getInfo();

		this._info = {
			id: info.ID,
			devcat: info.devcat,
			subcat: info.subcat,
			firmware: info.firmware
		};

		return this.info;
	}

	public async syncConfig(){
		const config = await this.getConfig();

		this._config = {
			autoLED: config.Flags.autoLED,
			autoLinking: config.Flags.autoLinking,
			deadman: config.Flags.deadman,
			monitorMode: config.Flags.monitorMode
		};

		return this.config;
	}

	public async syncLinks(){
		this._links= await this.getAllLinks();

		return this.links;
	}

	//#endregion

	//#region Modem Control

	public async setConfig(autoLinking: boolean, monitorMode: boolean, autoLED: boolean, deadman: boolean){
		/* Configuration byte */
		let flagByte = 0x00;

		if(!autoLinking) flagByte |= 0x80; //1000 0000
		if(monitorMode)  flagByte |= 0x40; //0100 0000
		if(!autoLED)     flagByte |= 0x20; //0010 0000
		if(!deadman)     flagByte |= 0x10; //0001 0000

		/* Allocating command buffer */
		const command = PacketID.SetIMConfiguration
		const commandBuffer = Buffer.alloc(3);

		/* Creating command */
		commandBuffer.writeUInt8(0x02,     0); //PLM Command
		commandBuffer.writeUInt8(command,  1); //Set IM Configuration
		commandBuffer.writeUInt8(flagByte, 2); //IM Configuration Flags

		/* Sending command */
		const ackPacket = await this.queueCommand(commandBuffer) as Packet.SetIMConfiguration;

		/* Returning ack */
		return ackPacket.ack;
	}

	public async setCategory(cat: Byte, subcat: Byte, firmware: Byte = 0xff){
		/* Allocating command buffer */
		const command = PacketID.SetHostDeviceCategory;
		const commandBuffer = Buffer.alloc(5);

		/* Creating command */
		commandBuffer.writeUInt8(0x02,     0); //PLM Command
		commandBuffer.writeUInt8(command,  1); //Set Cat and Subcat
		commandBuffer.writeUInt8(cat,      2); //Cat
		commandBuffer.writeUInt8(subcat,   3); //Subcat
		commandBuffer.writeUInt8(firmware, 4); //Legacy Firmware version

		/* Sending command */
		const ackPacket = await this.queueCommand(commandBuffer) as Packet.SetHostDeviceCategory;

		/* Returning ack */
		return ackPacket.ack;
	}

	public async setLed(state: boolean){
		/* Allocating command buffer */
		const command = state ? PacketID.LEDOn : PacketID.LEDOff;
		const commandBuffer = Buffer.alloc(2);

		/* Creating command */
		commandBuffer.writeUInt8(0x02, 0);
		commandBuffer.writeUInt8(command, 1);

		/* Sending command */
		const ackPacket = await this.queueCommand(commandBuffer) as Packet.LEDOn | Packet.LEDOff;

		/* Returning ack */
		return ackPacket.ack;
	}

	public async sleep(){
		/* Allocating command buffer */
		const command = PacketID.RFSleep;
		const commandBuffer = Buffer.alloc(4);

		/* Creating command */
		commandBuffer.writeUInt8(0x02, 0);    //PLM Command
		commandBuffer.writeUInt8(command, 1); //RF Sleep Byte
		commandBuffer.writeUInt8(0x00, 2);    //Command 1 of Ack (Reason for sleep)
		commandBuffer.writeUInt8(0x00, 3);    //Command 2 of Ack (Reason for sleep)

		/* Sending command */
		const ackPacket = await this.queueCommand(commandBuffer) as Packet.RFSleep;

		/* Returning ack */
		return ackPacket.ack;
	}

	public async wake(){
		/* Allocating command buffer */
		const commandBuffer = Buffer.alloc(1);

		/* Creating command */
		commandBuffer.writeUInt8(0x02, 0); //PLM Command

		/* Sending command */
		return this.queueCommand(commandBuffer);

		/* Waiting 40 milliseconds for modem to wake up */
		await delay(40);

		/* Responding after wake up */
		return true;
	}

	/**
	 *
	 * Resets the Insteon PowerLinc Modem.
	 *
	 * WARNING: This erases all links and data!
	 */
	public async reset(){
		/* Allocating command buffer */
		const command = PacketID.ResetIM;
		const commandBuffer = Buffer.alloc(2);

		/* Creating command */
		commandBuffer.writeUInt8(0x02, 0);    //PLM Command
		commandBuffer.writeUInt8(command, 1); //Reset Byte

		/* Sending command */
		const ackPacket = await this.queueCommand(commandBuffer) as Packet.RFSleep;

		/* Returning ack */
		return ackPacket.ack;
	}

	public close(){
		return this.port.isOpen ? this.port.close()
		                        : true;
	}

	//#endregion

	//#region All Link Commands

	public async manageAllLinkRecord(deviceID: string | Byte[], group: Byte, operation: AllLinkRecordOperation, type: AllLinkRecordType, linkData: Byte[], flagsOverride?: Byte){
		/* Parsing out device ID */
		if(typeof deviceID === 'string' ){
			deviceID = deviceID.split('.').map((byte)=> parseInt(byte, 16) as Byte);
		}

		/* Standard Insteon PLM ALL-Link Record Flags:
		 * Bit 7 (0x80) = Record in use, Bit 6 (0x40) = Controller(1)/Responder(0), Bit 5 (0x20) = 1, Bit 1 (0x02) = High-water used.
		 * Controller = 0xE2, Responder = 0xA2. */
		const flags: Byte = flagsOverride !== undefined
			? flagsOverride
			: (type === AllLinkRecordType.Controller ? 0xE2 : 0xA2);

		/* Allocating command buffer */
		const command = PacketID.ManageAllLinkRecord;
		const commandBuffer = Buffer.alloc(11);

		/* Creating command */
		commandBuffer.writeUInt8(0x02, 0);         //PLM Command
		commandBuffer.writeUInt8(command, 1);      //Modify All link record
		commandBuffer.writeUInt8(operation, 2);    //Modify First Controller Found or Add
		commandBuffer.writeUInt8(flags, 3);        //Flags
		commandBuffer.writeUInt8(group, 4);        //Group
		commandBuffer.writeUInt8(deviceID[0], 5);  //ID
		commandBuffer.writeUInt8(deviceID[1], 6);  //ID
		commandBuffer.writeUInt8(deviceID[2], 7);  //ID
		commandBuffer.writeUInt8(linkData[0], 8);  //Link Data 1
		commandBuffer.writeUInt8(linkData[1], 9);  //Link Data 2
		commandBuffer.writeUInt8(linkData[2], 10); //Link Data 3

		/* Sending command */
		const packet = await this.queueCommand(commandBuffer) as Packet.ManageAllLinkRecord;

		/* Returning ack of command */
		return packet.ack;
	}

	public async startLinking(type: AllLinkRecordType, group: Byte){
		/* Allocating command buffer */
		const command = PacketID.StartAllLinking;
		const commandBuffer = Buffer.alloc(4);

		/* Creating command */
		commandBuffer.writeUInt8(0x02, 0);    //PLM Command
		commandBuffer.writeUInt8(command, 1); //Start Linking Byte
		commandBuffer.writeUInt8(type, 2);    //Link Code
		commandBuffer.writeUInt8(group, 3);   //Group

		/* Sending command */
		const packet = await this.queueCommand(commandBuffer) as Packet.StartAllLinking;

		/* Returning ack of command */
		return packet.ack;
	}

	public async startUnlinking(group: Byte){
		/* Allocating command buffer */
		const command = PacketID.StartAllLinking;
		const commandBuffer = Buffer.alloc(4);

		/* Creating command */
		commandBuffer.writeUInt8(0x02, 0);    //PLM Command
		commandBuffer.writeUInt8(command, 1); //Start Linking Byte
		commandBuffer.writeUInt8(0xFF, 2);    //Link Code
		commandBuffer.writeUInt8(group, 3);   //Group

		/* Sending command */
		const packet = await this.queueCommand(commandBuffer) as Packet.StartAllLinking;

		/* Returning ack of command */
		return packet.ack;
	}

	public async cancelLinking(){
		/* Allocating command buffer */
		const command = PacketID.CancelAllLinking;
		const commandBuffer = Buffer.alloc(2);

		/* Creating command */
		commandBuffer.writeUInt8(0x02, 0);    //PLM Command
		commandBuffer.writeUInt8(command, 1); //Start Linking Byte

		/* Sending command */
		const packet = await this.queueCommand(commandBuffer) as Packet.CancelAllLinking;

		/* Returning ack of command */
		return packet.ack;
	}

	public getFirstAllLinkRecord = () => new Promise<Packet.AllLinkRecordResponse | null>((resolve, reject) => {
		const command = PacketID.GetFirstAllLinkRecord;
		const commandBuffer = Buffer.alloc(2);
		commandBuffer.writeUInt8(0x02, 0);
		commandBuffer.writeUInt8(command, 1);

		const onData = (data: Packet.AllLinkRecordResponse) => resolve(data);
		const onAck = (data: Packet.GetFirstAllLinkRecord) => {
			if(!data.ack){
				this.removeListener(['p', PacketID.AllLinkRecordResponse.toString(16)], onData);
				resolve(null);
			}
		};

		this.once(['p', command.toString(16)], onAck);
		this.once(['p', PacketID.AllLinkRecordResponse.toString(16)], onData);

		this.queueCommand(commandBuffer).catch(err => {
			this.removeListener(['p', command.toString(16)], onAck);
			this.removeListener(['p', PacketID.AllLinkRecordResponse.toString(16)], onData);
			reject(err);
		});
	});

	public getNextAllLinkRecord = () => new Promise<Packet.AllLinkRecordResponse | null>((resolve, reject) => {
		const command = PacketID.GetNextAllLinkRecord;
		const commandBuffer = Buffer.alloc(2);
		commandBuffer.writeUInt8(0x02, 0);
		commandBuffer.writeUInt8(command, 1);

		const onData = (data: Packet.AllLinkRecordResponse) => resolve(data);
		const onAck = (data: Packet.GetNextAllLinkRecord) => {
			if(!data.ack){
				this.removeListener(['p', PacketID.AllLinkRecordResponse.toString(16)], onData);
				resolve(null);
			}
		};

		this.once(['p', command.toString(16)], onAck);
		this.once(['p', PacketID.AllLinkRecordResponse.toString(16)], onData);

		this.queueCommand(commandBuffer).catch(err => {
			this.removeListener(['p', command.toString(16)], onAck);
			this.removeListener(['p', PacketID.AllLinkRecordResponse.toString(16)], onData);
			reject(err);
		});
	});


	//#endregion

	//#region Send Commands

	public async sendAllLinkCommand(group: Byte, cmd1: Byte, cmd2: Byte){
		/* Allocating command buffer */
		const command = PacketID.SendAllLinkCommand;
		const commandBuffer = Buffer.alloc(5);

		/* Creating command */
		commandBuffer.writeUInt8(0x02,  0);   //PLM Command
		commandBuffer.writeUInt8(command, 1); //Standard Length Message
		commandBuffer.writeUInt8(group, 2);   //Device High Address Byte
		commandBuffer.writeUInt8(cmd1,  3);   //Device Middle Address Byte
		commandBuffer.writeUInt8(cmd2,  4);   //Device Low Address Byte

		/* Sending command */
		const packet = await this.queueCommand(commandBuffer) as Packet.AllLinkCleanupStatusReport;

		if(!packet.status)
			throw Error('Failed to send all link command');
		else
			return packet;
	}

	public async sendStandardCommand(deviceID: string | Byte[], cmd1: Byte = 0x00, cmd2: Byte = 0x00, flags: Byte = 0x0F){
		/* Parsing out device ID */
		if(typeof deviceID === 'string' ){
			deviceID = deviceID.split('.').map((byte)=> parseInt(byte, 16) as Byte);
		}

		/* Allocating command buffer */
		const command = PacketID.SendInsteonMessage;
		const commandBuffer = Buffer.alloc(8);

		/* Creating command */
		commandBuffer.writeUInt8(0x02, 0);        //PLM Command
		commandBuffer.writeUInt8(command, 1);     //Standard Length Message
		commandBuffer.writeUInt8(deviceID[0], 2); //Device High Address Byte
		commandBuffer.writeUInt8(deviceID[1], 3); //Device Middle Address Byte
		commandBuffer.writeUInt8(deviceID[2], 4); //Device Low Address Byte
		commandBuffer.writeUInt8(flags, 5);       //Message Flag Byte
		commandBuffer.writeUInt8(cmd1, 6);        //Command Byte 1
		commandBuffer.writeUInt8(cmd2, 7);        //Command Byte 2

		/* Sending command */
		const packet = await this.queueCommand(commandBuffer) as Packet.StandardMessageRecieved;

		/* Returning ack of command */
		return packet;
	}

	public async sendExtendedCommand(deviceID: string | Byte[], cmd1: Byte = 0x00, cmd2: Byte = 0x00, extendedData: Byte[], flags: Byte = 0x1F){
		/* Parsing out device ID */
		if(typeof deviceID === 'string' ){
			deviceID = deviceID.split('.').map((byte)=> parseInt(byte, 16) as Byte);
		}

		/* Allocating command buffer */
		const command = PacketID.SendInsteonMessage;
		const commandBuffer = Buffer.alloc(22);

		/* Creating command */
		commandBuffer.writeUInt8(0x02, 0);                      //PLM Command
		commandBuffer.writeUInt8(command, 1);                   //Standard Length Message
		commandBuffer.writeUInt8(deviceID[0], 2);               //Device High Address Byte
		commandBuffer.writeUInt8(deviceID[1], 3);               //Device Middle Address Byte
		commandBuffer.writeUInt8(deviceID[2], 4);               //Device Low Address Byte
		commandBuffer.writeUInt8(flags, 5);                     //Message Flag Byte
		commandBuffer.writeUInt8(cmd1, 6);                      //Command Byte 1
		commandBuffer.writeUInt8(cmd2, 7);                      //Command Byte 2
		commandBuffer.writeUInt8(extendedData[0]  || 0x00, 8);  //User Data 1
		commandBuffer.writeUInt8(extendedData[1]  || 0x00, 9);  //User Data 2
		commandBuffer.writeUInt8(extendedData[2]  || 0x00, 10); //User Data 3
		commandBuffer.writeUInt8(extendedData[3]  || 0x00, 11); //User Data 4
		commandBuffer.writeUInt8(extendedData[4]  || 0x00, 12); //User Data 5
		commandBuffer.writeUInt8(extendedData[5]  || 0x00, 13); //User Data 6
		commandBuffer.writeUInt8(extendedData[6]  || 0x00, 14); //User Data 7
		commandBuffer.writeUInt8(extendedData[7]  || 0x00, 15); //User Data 8
		commandBuffer.writeUInt8(extendedData[8]  || 0x00, 16); //User Data 9
		commandBuffer.writeUInt8(extendedData[9]  || 0x00, 17); //User Data 10
		commandBuffer.writeUInt8(extendedData[10] || 0x00, 18); //User Data 11
		commandBuffer.writeUInt8(extendedData[11] || 0x00, 19); //User Data 12
		commandBuffer.writeUInt8(extendedData[12] || 0x00, 20); //User Data 13
		commandBuffer.writeUInt8(extendedData[13] || 0x00, 21); //User Data 14

		/* Sending command */
		const packet = await this.queueCommand(commandBuffer) as Packet.ExtendedMessageRecieved;

		/* Returning ack of command */
		return packet;
	}

	//#endregion

	//#region Queue Functions

	private processQueue = (task: QueueTaskData, callback: AsyncResultCallback<AnyPacket>) => {

		let timer: ReturnType<typeof setTimeout>;

		const targetAddr = (task.length >= 5 && task[1] === PacketID.SendInsteonMessage)
			? toAddressString([task[2] as Byte, task[3] as Byte, task[4] as Byte])
			: '**';
		const ackEventPath = ['p', '*', MessageSubtype.ACKofDirectMessage.toString(16), targetAddr];
		const nakEventPath = ['p', '*', MessageSubtype.NAKofDirectMessage.toString(16), targetAddr];

		const onPacket = (p: Packet.Packet) => {

			// Clearing timeout
			clearTimeout(timer);

			const isNetworkPacket =  p.type === PacketID.SendInsteonMessage
														|| p.type === PacketID.SendAllLinkCommand;

			if(isNetworkPacket && p.ack){

				if(p.type == PacketID.SendInsteonMessage){
					// Waiting for ACK or NAK of direct message strictly from the target device
					this.once(ackEventPath, onNetworkPacket);
					this.once(nakEventPath, onNetworkPacket);
				}
				else if(p.type == PacketID.SendAllLinkCommand){
					// Waiting for ack of direct message
					this.once(['p',  PacketID.AllLinkCleanupStatusReport.toString(16), '**'], onSceneCleanupPacket);
				}

				// Setting a timeout of 10sec for network messages and 100 ms for modem messages
				timer = setTimeout(onNetworkTimeout, 10000);
			}
			else if(isNetworkPacket && !p.ack){
				callback(Error('Modem could not send packet, not ready'), p);
			}
			else{
				// Successful callback with packet
				callback(null, p);
			}
		}

		const onModemTimeout = () => {
			const timeoutMsg = "No response received within timeout";

			debug(timeoutMsg);

			this.removeListener(['p', task[1].toString(16)], onPacket);

			callback(Error(timeoutMsg));
		}

		const onNetworkPacket = (packet: Packet.StandardMessageRecieved | Packet.ExtendedMessageRecieved) => {
			// Clearing timeout & both ACK/NAK listeners
			clearTimeout(timer);
			this.removeListener(ackEventPath, onNetworkPacket);
			this.removeListener(nakEventPath, onNetworkPacket);

			// Waiting 500 ms for modem to be ready
			this.requestQueue.pause();
			debug('[!]: Paused queue');

			setTimeout(_ => {
				debug('[!]: Resuming queue');
				this.requestQueue.resume();
			}, 500);

			if (packet.Flags.subtype === MessageSubtype.ACKofDirectMessage) {
				callback(null, packet);
			} else if (packet.Flags.subtype === MessageSubtype.NAKofDirectMessage && packet.cmd2 === 0xFF) {
				callback(Error('Device rejected command (not linked to this PLM — link via Set button)'), packet);
			} else {
				callback(Error(packet.Flags.Subtype || 'Device NAK'), packet);
			}
		}

		const onSceneCleanupPacket = (packet: Packet.AllLinkCleanupStatusReport) => {
			clearTimeout(timer);

			callback(null, packet);
		}

		const onNetworkTimeout = () => {
			const timeoutMsg = "No device response received within timeout";

			debug(timeoutMsg);

			this.removeListener(ackEventPath, onNetworkPacket);
			this.removeListener(nakEventPath, onNetworkPacket);

			callback(Error(timeoutMsg));
		}

		// Once we hear an echo (same command back) the modem is ready for another command
		this.once(['p', task[1].toString(16)], onPacket);

		// Attempting to write command to modem
		try{
			this.emit('tx', task);
			const isSuccessful = this.port.write(task);

			if(!isSuccessful){
				callback(Error('Could not write to modem'));
				return;
			}

			// Setting a timeout of 10sec for network messages and 100 ms for modem messages
			timer = setTimeout(onModemTimeout, 1000);
		}
		catch(error: any){
			callback(error instanceof Error ? error : new Error(String(error)));
		}
	}

	// Queues the command with a timeout
	private queueCommand(command: Buffer){
		return this._queueCommand(command);
	}

	//#endregion

	//#region Port Handlers

	private handlePortOpen = async (options?: ModemOptions) => {
		/* Updating connected */
		this.connected = true;

		/* Emitting connected and syncing */
		this.emit('connected');
		this.emit(['e', 'connected']);

		/* Inital Sync of info */
		try{
			if(options?.syncInfo ?? true)
				await this.syncInfo();

			if(options?.syncConfig ?? true)
				await this.syncConfig();

			if(options?.syncLinks ?? true)
				await this.syncLinks();
		}
		catch(error){
			this.emit('error', error);
			this.emit(['e', 'error'], error);
			return;
		}

		/* Emitting ready */
		this.emit('ready');
		this.emit(['e', 'ready']);
	}

	private handlePortError = (error: Error)=>{
		/* Updating connected */
		this.connected = this.port.isOpen;

		/* Emitting error */
		this.emit('error', error);
		this.emit(['e', 'error'], error);
	}

	private handlePortClose = ()=>{
		/* Updating connected */
		this.connected = false;

		/* Emitting disconnect */
		this.emit('disconnected');
		this.emit(['e', 'disconnected']);
	}

	//#endregion

	//#region Packet Handlers

	private handlePacket = (packet: Packet.Packet) => {

		/* Emitting packet for others to use */
		this.emit('packet', packet);

		if(this.options?.debug){
			if(packet.type === PacketID.SendInsteonMessage){
				const p = packet as Packet.SendInsteonMessage;
				debug(`[→][${toAddressString(p.to)}][${(p.flags & 0x10) == 16 ? 'E' : 'S'}][${p.Type}]: ${toHex(p.cmd1)} ${toHex(p.cmd2)} ${p.extendedData? p.extendedData.map(toHex) : ''}`);
			}
			else if(packet.type === PacketID.ExtendedMessageReceived || packet.type === PacketID.StandardMessageReceived){
				const p = packet as Packet.StandardMessageRecieved | Packet.ExtendedMessageRecieved;
				debug(`[←][${toAddressString(p.from)}][${p.Flags.extended ? 'E' : 'S'}][${p.Flags.Subtype}]: ${toHex(p.cmd1)} ${toHex(p.cmd2)} ${p.Flags.extended ? p.extendedData.map(toHex) : ''}`);
			}
			else{
				debug(`[⇄][${packet.Type}]: ${packet.cmd1? toHex(packet.cmd1) : ''} ${packet.cmd2? toHex(packet.cmd2) : ''}`);
			}
		}

		/* Checking if packet is from a device */
		if(packet.type === PacketID.StandardMessageReceived || packet.type === PacketID.ExtendedMessageReceived){
			let p = packet as Packet.StandardMessageRecieved;

			const deviceID = toAddressString(p.from);

			this.emit(['p', p.type.toString(16), p.Flags.subtype.toString(16), deviceID], p);
		}
		else {
			this.emit(['p', packet.type.toString(16)], packet);
		}
	}

	//#endregion

	//#region Static Methods

	public static async getPlmPorts(){
		const devices = await SerialPort.list();

		return devices.filter(d => d.vendorId === '0403' && d.productId === '6001');
	}

	public static async getPlmDevices(): Promise<FoundModemDevice[]>{
		const ports = await this.getPlmPorts();

		const promises = ports.map((p) => {
			return new Promise<FoundModemDevice>((res) => {
				let settled = false;
				const plm = new PowerLincModem(p.path, {syncConfig: false, syncLinks: false});
				const timer = setTimeout(() => {
					if(settled) return;
					settled = true;
					plm.close();
					res({ port: p.path, error: 'Timed out probing PLM' });
				}, 5000);

				plm.on('ready', () => {
					if(settled) return;
					settled = true;
					clearTimeout(timer);
					res({
						id: plm.info.id,
						port: p.path,
						path: p.path,
						info: PowerLincModem.getFullDeviceInfo(plm.info.devcat, plm.info.subcat, plm.info.firmware)
					} as any);
					plm.close();
				});

				plm.on('error', (e: Error) => {
					if(settled) return;
					settled = true;
					clearTimeout(timer);
					res({
						port: p.path,
						path: p.path,
						error: e.message,
					} as any);
					plm.close();
				});
			});
		});

		return Promise.all(promises);
	}

	public static getFullDeviceInfo = (cat: Byte, subcat: Byte, firmware: Byte): Device | undefined => {
		let info = deviceDB.devices.find(d => Number(d.cat) === cat && Number(d.subcat) === subcat) as Device;

		if(info !== undefined){
			info.firmware = `0x${firmware.toString(16).toUpperCase()}`;
		}

		return info;
	}

	//#endregion

	//#region Device Methods

	/* Send an insteon command from the modem to a device to find out what it is */
	public queryDeviceInfo = (deviceID: Byte[] | string, timeoutMs: number = 5000) => new Promise<DeviceInfo>((resolve, reject) => {
		const addrBytes: Byte[] = typeof deviceID === 'string'
			? deviceID.split('.').map(b => parseInt(b, 16) as Byte)
			: deviceID;
		const addrStr = toAddressString(addrBytes);
		const eventPath = ['p', PacketID.StandardMessageReceived.toString(16), MessageSubtype.BroadcastMessage.toString(16), addrStr];
		const extEventPath = ['p', PacketID.ExtendedMessageReceived.toString(16), MessageSubtype.DirectMessage.toString(16), addrStr];
		let settled = false;
		let ackedIdRequest = false;

		const cleanup = () => {
			clearTimeout(timer);
			this.removeListener(eventPath, onBroadcast);
			this.removeListener(extEventPath, onProductData);
		};

		const onBroadcast = (data: Packet.StandardMessageRecieved) => {
			if(settled) return;
			settled = true;
			cleanup();
			resolve({
				cat: data.to[0],
				subcat: data.to[1],
				firmware: data.to[2],
				hardware: data.cmd2
			});
		};

		const onProductData = (data: Packet.ExtendedMessageRecieved) => {
			if(settled || data.cmd1 !== 0x03 || !Array.isArray(data.extendedData) || data.extendedData.length < 7) return;
			settled = true;
			cleanup();
			resolve({
				cat: data.extendedData[4],
				subcat: data.extendedData[5],
				firmware: data.extendedData[6] ?? 0,
				hardware: data.extendedData[7] ?? 0
			});
		};

		let timer = setTimeout(() => {
			if(settled) return;
			if(ackedIdRequest) {
				// Device ACKed 0x10 0x00 but did not emit a follow-up Broadcast (common on awake battery sensors like 2842-222).
				// Fall back to Product Data Request (0x03 0x00), which returns cat/subcat/firmware in a direct extended packet.
				debug(`queryDeviceInfo: ${addrStr} ACKed 0x10 without broadcast — falling back to 0x03 Product Data Request`);
				this.on(extEventPath, onProductData);
				timer = setTimeout(() => {
					if(settled) return;
					settled = true;
					cleanup();
					const err: any = new Error('No device response received within timeout');
					err.deviceAcked = true;
					reject(err);
				}, 4500);
				this.sendStandardCommand(addrBytes, 0x03, 0x00).catch((err: any) => {
					if(settled) return;
					settled = true;
					cleanup();
					const out: any = err instanceof Error ? err : new Error(String(err || 'Failed to query product data'));
					out.deviceAcked = true;
					reject(out);
				});
				return;
			}
			settled = true;
			cleanup();
			reject(new Error('No device response received within timeout'));
		}, timeoutMs);

		this.once(eventPath, onBroadcast);

		debug(`queryDeviceInfo: ${addrStr}`);
		this.sendStandardCommand(addrBytes, 0x10, 0x00).then(() => {
			ackedIdRequest = true;
		}).catch((err: any) => {
			if(settled) return;
			settled = true;
			cleanup();
			reject(err instanceof Error ? err : new Error(String(err || 'Failed to query device')));
		});
	});

	public async queryFullDeviceInfo(deviceID: Byte[]){
		const info = await this.queryDeviceInfo(deviceID);

		return PowerLincModem.getFullDeviceInfo(info.cat, info.subcat, info.firmware);
	}


	/**
	 * Factory method for creating a device instance of the correct type
	 * e.g. user inputs aa.bb.cc, modem queries the device and finds out it's a dimmer
	 * thus returns an instance of a DimmableLightingDevice
	 **/
	public async getDeviceInstance(deviceID: Byte[], options?: DeviceOptions){
		const info = await this.queryDeviceInfo(deviceID);

		const DeviceClass = await Utilities.getDeviceClass(info.cat, info.subcat);

		if(DeviceClass == null)
			throw new Error('Device does not have class map');

		return new DeviceClass(deviceID, this, options);
	}

	//#endregion

	//#region Management Methods

	public linkDevice = (address: Byte[], group: Byte = 0x01, type: AllLinkRecordType = AllLinkRecordType.Controller) => new Promise<ModemLink[]>((resolve, reject) => {
		let settled = false;
		const eventPath = ['p', PacketID.AllLinkingCompleted.toString(16), '**'];

		const cleanup = () => {
			clearTimeout(timer);
			this.removeListener(eventPath, onComplete);
		};

		const onComplete = async () => {
			if(settled) return;
			settled = true;
			cleanup();
			try{
				resolve(await this.syncLinks());
			}catch(e){
				reject(e);
			}
		};

		const timer = setTimeout(() => {
			if(settled) return;
			settled = true;
			cleanup();
			this.cancelLinking().catch(() => {});
			reject(new Error('Linking timed out — device did not complete linking'));
		}, 10000);

		this.once(eventPath, onComplete);

		(async () => {
			let cStarted = type === AllLinkRecordType.Controller
				? await this.startLinking(type, group)
				: await InsteonDevice.enterLinking(this, address, group);
			if(!cStarted) throw new Error('Could not start controller linking');

			await delay(2000);

			let rStarted = type === AllLinkRecordType.Controller
				? await InsteonDevice.enterLinking(this, address, group)
				: await this.startLinking(type, group);
			if(!rStarted) throw new Error('Could not start responder linking');
		})().catch((err: any) => {
			if(settled) return;
			settled = true;
			cleanup();
			this.cancelLinking().catch(() => {});
			reject(err instanceof Error ? err : new Error(String(err || 'Linking failed')));
		});
	});

	public unlinkDevice = (address: Byte[], group: Byte = 0x01, type: AllLinkRecordType = AllLinkRecordType.Controller) => new Promise<ModemLink[]>((resolve, reject) => {
		let settled = false;
		const eventPath = ['p', PacketID.AllLinkingCompleted.toString(16), '**'];

		const cleanup = () => {
			clearTimeout(timer);
			this.removeListener(eventPath, onComplete);
		};

		const onComplete = async () => {
			if(settled) return;
			settled = true;
			cleanup();
			try{
				resolve(await this.syncLinks());
			}catch(e){
				reject(e);
			}
		};

		const timer = setTimeout(() => {
			if(settled) return;
			settled = true;
			cleanup();
			this.cancelLinking().catch(() => {});
			reject(new Error('Unlinking timed out — device did not respond'));
		}, 10000);

		this.once(eventPath, onComplete);

		(async () => {
			let cStarted = type === AllLinkRecordType.Controller
				? await this.startUnlinking(group)
				: await InsteonDevice.enterUnlinking(this, address, group);
			if(!cStarted) throw new Error('Could not start controller unlinking');

			await delay(2000);

			let rStarted = type === AllLinkRecordType.Controller
				? await InsteonDevice.enterUnlinking(this, address, group)
				: await this.startUnlinking(group);
			if(!rStarted) throw new Error('Could not start responder unlinking');
		})().catch((err: any) => {
			if(settled) return;
			settled = true;
			cleanup();
			this.cancelLinking().catch(() => {});
			reject(err instanceof Error ? err : new Error(String(err || 'Unlinking failed')));
		});
	});

	public listLinkedDevices(){

		return this.links.reduce((arr: string[], l, i) => {

			let stringID = toAddressString(l.device);

			if(!arr.includes(stringID))
				arr.push(stringID);

			return arr;

		}, []);
	}

	//#endregion
};

//#endregion
