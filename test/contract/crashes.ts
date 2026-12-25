import { spawn } from 'child_process';
import type { ChildProcess } from 'child_process';
import { join } from 'path';
import { defineTask } from '../../src';
import type { TaskOptions } from '../../src';
import { TIMING } from '../../src/timing';
import { sleep, until, workbench } from '../support/brokers';
import type { TestBroker } from '../support/brokers';
import { TcpProxy } from '../support/tcpProxy';

const patience = { timeout: '15s' } as const;

/** What happens to tasks when the process that runs them dies, and when a process ends by itself. */
export function crashes(broker: TestBroker): void {
    const { start, open, namespace } = workbench(broker);
    const { lockMs, stalledCheckMs } = TIMING;
    beforeEach(() => void Object.assign(TIMING, { lockMs: 1000, stalledCheckMs: 400 }));
    afterEach(() => void Object.assign(TIMING, { lockMs, stalledCheckMs }));

    const children = new Set<ChildProcess>();
    afterEach(() => children.forEach((child) => child.kill('SIGKILL')));

    /** Starts `child.ts`. */
    function run(scenario: 'run' | 'die' | 'add' | 'look' | 'stop' | 'serve', url = broker.url) {
        const hook = join(__dirname, '../support/typescript.cjs');
        const child = spawn(process.execPath, ['-r', hook, join(__dirname, '../support/child.ts'), scenario, url, namespace()]);
        children.add(child);
        const process_ = { child, out: '', code: undefined as number | null | undefined };
        for (const stream of [child.stdout, child.stderr]) stream.on('data', (data) => (process_.out += data));
        child.on('close', (code) => {
            process_.code = code;
            children.delete(child);
        });
        return process_;
    }

    const recorder = (name: string, options: Partial<TaskOptions<any, any>> = {}) => {
        const ran: unknown[] = [];
        const task = defineTask<any, any>({ name, run: (text, { attempt }) => (ran.push(attempt), `did ${text}`), ...options });
        return { ran, task };
    };

    test('a task whose process dies is run again by another one, but not if it is a `once` task', async () => {
        const work = recorder('work');
        const pay = recorder('pay', { once: true });
        open([work.task, pay.task]);
        const [again, once] = [await work.task.delay('work'), await pay.task.delay('pay')];
        const first = run('run');
        await until(() => /started work/.test(first.out) && /started pay/.test(first.out), 20_000);
        first.child.kill('SIGKILL');
        await until(() => first.code !== undefined);

        const other = [recorder('work'), recorder('pay', { once: true })];
        const { log } = start(other.map(({ task }) => task));
        await expect(again.get(patience)).resolves.toBe('did work');
        await expect(once.get(patience)).rejects.toThrow(/ failed: unknown whether it has ended: the process that ran it died or lost the broker$/);
        expect(other.map(({ ran }) => ran)).toEqual([[1], []]); // a death is not an attempt that failed
        await expect(once.status()).resolves.toMatchObject({ state: 'failure', attempts: 1 });
        const lines = log.at('Warn').filter((line) => /the process that ran it died or lost the broker, so another one takes it over/.test(line));
        expect(lines).toHaveLength(2);
        expect(log.at('Error')).toEqual([expect.stringMatching(/^\[queue\] pay \(.+\): not run again, it is a `once` task$/)]);
    });

    test('a `once` task whose process has died runs again if somebody decides so in a dashboard, but not twice', async () => {
        const { task } = recorder('pay', { once: true });
        const { extension } = open([task]);
        const result = await task.delay('pay');
        const [queue] = await extension.queues();
        const again = async () => (await queue.getJob(`pay/${result.id}`))!.retry();

        for (const start_ of [() => undefined, again]) {
            await start_();
            const victim = run('run');
            await until(() => /started pay/.test(victim.out), 20_000);
            victim.child.kill('SIGKILL');
            const { ran, task: other } = recorder('pay', { once: true });
            const { extension: worker } = start([other]);
            await expect(result.get(patience)).rejects.toThrow(/ failed: unknown whether it has ended: the process that ran it died or lost the broker$/);
            expect(ran).toEqual([]);
            await worker.stop();
        }
        await again();
        const { task: last } = recorder('pay', { once: true });
        start([last]);
        await expect(result.get(patience)).resolves.toBe('did pay');
    });

    test('a task that takes its process with it for the fourth time is given up', async () => {
        const { task } = recorder('work');
        open([task]);
        const result = await task.delay('poison');
        for (let death = 1; death <= 4; death++) {
            const victim = run('die');
            await until(() => victim.code !== undefined, 20_000);
            expect(victim.out).toMatch(/started poison\n$/);
        }
        const { ran, task: last } = recorder('work');
        const { log } = start([last]);
        await expect(result.get(patience)).rejects.toThrow(/ failed: given up: the process that ran it died or lost the broker 4 times$/);
        expect(ran).toEqual([]);
        expect(log.at('Error')).toEqual([expect.stringMatching(/^\[queue\] work \(.+\): given up: .+ 4 times$/)]);
        await expect((await last.delay('next')).get(patience)).resolves.toBe('did next');
    });

    test('a process that only works waits for its broker, however long that takes', async () => {
        const { proxy, url } = await TcpProxy.before(broker.url);
        await proxy.down();
        const worker = run('run', url);
        await until(() => /trying again/.test(worker.out), 20_000);
        await sleep(1500);
        expect(worker.code).toBeUndefined();
        await proxy.up();
        const { task } = recorder('work');
        open([task]);
        await task.delay('it');
        await until(() => /started it/.test(worker.out) || worker.code !== undefined);
        expect(worker.out).toMatch(/started it\n$/);
        await proxy.down();
    });

    test('Node.js finds nothing to warn of when the broker goes away and comes back', async () => {
        const { proxy, url } = await TcpProxy.before(broker.url);
        const worker = run('run', url);
        const { task } = recorder('work');
        open([task]);
        await task.delay('it');
        await until(() => /started it/.test(worker.out), 20_000);
        for (let n = 0; n < 2; n++) {
            await proxy.down();
            await sleep(300);
            await proxy.up();
            await sleep(1200);
        }
        expect(worker.out).toMatch(/trying again/);
        expect(worker.out).not.toMatch(/Warning/);
        await proxy.down();
    });

    test('a script that only adds ends by itself', async () => {
        const script = run('add');
        await until(() => script.code !== undefined, 20_000);
        expect(script).toMatchObject({ code: 0, out: expect.stringMatching(/added [0-9a-f-]{36}\n$/) });
        const { ran, task } = recorder('work');
        start([task]);
        await until(() => ran.length === 1);
    });

    test('a script that asks a queue of BullMQ gets its answer before it ends', async () => {
        const script = run('look');
        await until(() => script.code !== undefined, 20_000);
        expect(script).toMatchObject({ code: 0, out: expect.stringMatching(/waiting: 1\nwaiting: 1\nwaiting: 1\n$/) });
    });

    test('nothing holds up a script that has called stop()', async () => {
        const script = run('stop');
        await until(() => script.code !== undefined, 20_000);
        expect(script).toMatchObject({ code: 0, out: expect.stringMatching(/ended \d+ms after stop\(\)\n$/) });
        expect(Number(/ended (\d+)ms/.exec(script.out)![1])).toBeLessThan(300);
    });

    test('a process whose server is closed ends by itself', async () => {
        const server = run('serve');
        await until(() => server.code !== undefined, 20_000);
        expect(server.code).toBe(0);
        expect(server.out.trim().split('\n')).toEqual(
            expect.arrayContaining(['[queue] works on default', 'did it', '[queue] takes no more tasks', 'closed']),
        );
    });
}
