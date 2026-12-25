import { defineTask } from '../../src';
import type { TaskOptions } from '../../src';
import { TIMING } from '../../src/timing';
import { workbench } from './brokers';
import type { TestBroker } from './brokers';
import { TcpProxy } from './tcpProxy';

/** A workbench, and a connection to its broker that can be broken. */
export function breakable(broker: TestBroker) {
    const { open, start } = workbench(broker);
    const usual = { ...TIMING };
    const line = {} as { proxy: TcpProxy; url: string };
    beforeEach(async () => void Object.assign(line, await TcpProxy.before(broker.url)));
    afterEach(async () => {
        await line.proxy.down(); // after the workbench, which cleans up through it
        Object.assign(TIMING, usual);
    });
    return { open, start, line };
}

/** Saves time where it is clear that there will be no answer. */
export async function impatiently<T>(ask: () => Promise<T>): Promise<T> {
    const { callMs } = TIMING;
    TIMING.callMs = 1500;
    try {
        return await ask();
    } finally {
        TIMING.callMs = callMs;
    }
}

/** A task that writes down what it gets and returns it, for some of it only after a while. */
export function recorder(options: Partial<TaskOptions<any, any>> = {}, wait: Record<string, Promise<void>> = {}) {
    const ran: string[] = [];
    const run = async (text: string) => {
        ran.push(text);
        await wait[text];
        return `did ${text}`;
    };
    return { ran, work: defineTask<any, any>({ name: 'work', run, ...options }) };
}
