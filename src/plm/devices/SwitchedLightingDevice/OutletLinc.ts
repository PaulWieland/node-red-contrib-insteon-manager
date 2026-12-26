/* Libraries */
import SwitchedLightingDevice from './SwitchedLightingDevice';
import { Byte, Packet } from 'insteon-packet-parser';
import InsteonDevice from '../InsteonDevice';

/* Class for OutletLinc & Dual-Band On/Off Outlet (2663-222) */
export default class OutletLinc extends SwitchedLightingDevice {

	/**
	 * Switch Top (1) or Bottom (2) outlet on Dual-Band On/Off Outlet (2663-222).
	 * Outlet 1 = standard command (or extended d1=0x01); Outlet 2 = extended command with d1=0x02.
	 */
	public async switchOutlet(outlet: 1 | 2, state: boolean, fast: boolean = false): Promise<Packet.StandardMessageRecieved> {
		const cmd1: Byte = state ? (fast ? 0x12 : 0x11) : (fast ? 0x14 : 0x13);
		const cmd2: Byte = state ? 0xFF : 0x00;
		if (outlet === 1) {
			return this.sendInsteonCommand(cmd1, cmd2);
		}
		const extendedData: Byte[] = new Array(13).fill(0x00) as Byte[];
		extendedData[0] = 0x02;
		extendedData.push(InsteonDevice.calulateChecksum(cmd1, cmd2, extendedData));
		return this.sendInsteonCommand(cmd1, cmd2, extendedData);
	}

	/**
	 * Query both outlets' live state via Status Request 0x19 0x01.
	 * Bit 0 (0x01) = Top Outlet (Group 1), Bit 1 (0x02) = Bottom Outlet (Group 2).
	 */
	public async getOutletStatus(): Promise<{ top: boolean; bottom: boolean; raw: number }> {
		const pkt = await this.sendInsteonCommand(0x19, 0x01);
		const mask = Number(pkt?.cmd2 ?? 0);
		return {
			top: (mask & 0x01) !== 0,
			bottom: (mask & 0x02) !== 0,
			raw: mask
		};
	}
}