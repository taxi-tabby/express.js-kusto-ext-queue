import { queue } from '../../src';
import type { QueueExtension, QueueOptions, Task } from '../../src';
import { TIMING } from '../../src/timing';
import { init } from './log';
import type { RecordingLog } from './log';

export interface TestBroker {
    name: 'memory' | 'redis' | 'postgres';
    url: string;
}

/** Every test opens pools of its own, and PostgreSQL takes a hundred connections. */
TIMING.idleMs = 200;

const URLS = { memory: 'memory', redis: process.env.REDIS_URL, postgres: process.env.POSTGRES_URL };

/** Runs tests on one broker, or skips them if its address is not in the environment. One file for each, so that they run side by side. */
export function on(name: TestBroker['name'], tests: (broker: TestBroker) => void): void {
    const url = URLS[name];
    (url ? describe : describe.skip)(`on ${name}`, () => tests({ name, url: url ?? '' }));
}

export interface Opened {
    extension: QueueExtension;
    log: RecordingLog;
}

/** Opens extensions on one broker that see each other but nothing of other tests, and cleans up after them. */
export function workbench(broker: TestBroker) {
    const opened: Opened[] = [];
    let namespace = '';
    beforeEach(() => void (namespace = `t${Date.now().toString(36)}${Math.random().toString(36).slice(2, 7)}`));
    afterEach(async () => {
        const all = opened.splice(0);
        await Promise.all(all.map(({ extension }) => extension.stop(0)));
        for (const queue of (await all[0]?.extension.queues()) ?? []) await queue.obliterate({ force: true });
    });

    /** Without `start()`: it adds tasks but does not work on them. */
    const open = (tasks: Task<any, any>[], options: Partial<QueueOptions> = {}): Opened => {
        const extension = queue({ tasks, broker: broker.url, namespace, ...options });
        const one = { extension, log: init(extension) };
        opened.push(one);
        return one;
    };
    const start = (...args: Parameters<typeof open>): Opened => {
        const one = open(...args);
        one.extension.start();
        return one;
    };
    return { open, start, namespace: () => namespace };
}

export const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

/** Asks until the answer is a truthy value, and returns it. */
export async function until<T>(ask: () => T | Promise<T>, ms = 10_000): Promise<NonNullable<T>> {
    const end = Date.now() + ms;
    for (;;) {
        const answer = await ask();
        if (answer) return answer;
        if (Date.now() > end) throw new Error(`still ${String(answer)} after ${ms}ms: ${String(ask)}`);
        await sleep(10);
    }
}

/** Something to wait for that the test opens. */
export function gate(): { open(): void; readonly opened: Promise<void> } {
    let open!: () => void;
    const opened = new Promise<void>((resolve) => (open = resolve));
    return { open, opened };
}
