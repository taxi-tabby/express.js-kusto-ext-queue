import { chain, defineTask } from '../../src';
import type { QueueExtension, TaskOptions } from '../../src';
import { TIMING } from '../../src/timing';
import { gate, sleep, until, workbench } from '../support/brokers';
import type { TestBroker } from '../support/brokers';

const patience = { timeout: '10s' } as const;

/** Who works on what, and what happens to tasks when a process stops. */
export function workers(broker: TestBroker): void {
    const { open, start } = workbench(broker);
    const named = (name: string, run: TaskOptions<any, any>['run'], options: Partial<TaskOptions<any, any>> = {}) =>
        defineTask<any, any>({ name, run, ...options });

    /** What works on the tasks after the first one has stopped. A memory broker cannot be seen from outside. */
    const takeOver = (first: QueueExtension, create: () => any[]): void => {
        if (broker.name === 'memory') first.start();
        else start(create(), one);
    };
    const one = { queues: { default: { concurrency: 1 } } };

    test('stop() takes no more tasks, waits for those that are running, and lets others be added', async () => {
        const finish = gate();
        const ran: string[] = [];
        const create = () => [
            named('work', async (name: string, { signal }) => {
                ran.push(name);
                if (name === 'first') await finish.opened;
                return signal.aborted;
            }),
        ];
        const [work] = create();
        const { extension } = start([work], one);
        const first = await work.delay('first');
        await until(() => ran.length === 1);
        await work.delay('second');

        let stopped: boolean | undefined;
        const stopping = extension.stop(20_000).then((value) => (stopped = value));
        const third = await work.delay('third');
        await sleep(300);
        expect(stopped).toBeUndefined();
        finish.open();
        await stopping;
        expect(stopped).toBe(true);
        await expect(first.status()).resolves.toMatchObject({ state: 'success', result: false });
        await sleep(100);
        expect(ran).toEqual(['first']);
        await expect(extension.status()).resolves.toMatchObject({ default: { waiting: 2, active: 0 } });

        takeOver(extension, create);
        await work.asyncResult(third.id).get(patience);
        expect(ran).toEqual(['first', 'second', 'third']);
    });

    test('what does not end in time goes back in front of the others, as if it had not been started', async () => {
        const never = gate();
        const ran: string[] = [];
        const reasons: unknown[] = [];
        let stopped = false;
        const create = () => [
            named(
                'work',
                async (name: string, { attempt, previous, signal }) => {
                    ran.push(`${name} ${attempt} ${previous}`);
                    if (stopped || name === 'waiting') return;
                    signal.addEventListener('abort', () => reasons.push(signal.reason));
                    if (name === 'deaf') await never.opened;
                    else await new Promise((_, reject) => signal.addEventListener('abort', () => reject(signal.reason)));
                },
                { retries: 3 },
            ),
            named('before', () => 'result'),
        ];
        const [work, before] = create();
        const { extension, log } = start([work, before], { queues: { default: { concurrency: 2 } } });
        await chain(before.s(), work.s('attentive')).delay();
        await until(() => ran.length === 1);
        await work.delay('deaf');
        await until(() => ran.length === 2);
        const last = await work.delay('waiting');

        const asked = Date.now();
        await expect(extension.stop(200)).resolves.toBe(false);
        const took = Date.now() - asked;
        stopped = true;
        expect(took).toBeGreaterThanOrEqual(1150); // the grace, and a second for the one that is deaf
        expect(took).toBeLessThan(3400);
        expect(reasons).toHaveLength(2);
        for (const reason of reasons) expect(reason).toMatchObject({ name: 'AbortError', message: 'the server is stopping' });
        expect(log.at('Error')).toEqual([]);
        await expect(extension.status()).resolves.toMatchObject({ default: { waiting: 3, active: 0, delayed: 0, failed: 0 } });

        takeOver(extension, create);
        await work.asyncResult(last.id).get(patience);
        expect(ran.slice(2, 4).sort()).toEqual(['attentive 1 result', 'deaf 1 undefined']);
        expect(ran.slice(4)).toEqual(['waiting 1 undefined']);
        never.open();
    });

    test('a `once` task that does not end in time fails, and is not run again', async () => {
        const never = gate();
        let ran = 0;
        const work = named('work', () => (ran++, never.opened), { once: true });
        const { extension } = start([work]);
        const result = await work.delay();
        await until(() => ran === 1);
        await expect(extension.stop(0)).resolves.toBe(false);
        await expect(result.status()).resolves.toMatchObject({ state: 'failure', error: expect.stringMatching(/^unknown whether it has ended/) });
        extension.start();
        await sleep(200);
        expect(ran).toBe(1);
        never.open();
    });

    test('stop() can be called at any time, and start() again after it', async () => {
        const work = named('work', (n: number) => n);
        const { extension } = open([work]);
        await expect(extension.stop()).resolves.toBe(true);
        extension.start();
        extension.start();
        await expect((await work.delay(1)).get(patience)).resolves.toBe(1);
        const both = [extension.stop(), extension.stop(0)];
        await expect(Promise.all(both)).resolves.toEqual([true, true]);
        extension.start();
        await expect((await work.delay(2)).get(patience)).resolves.toBe(2);
        await expect(extension.stop()).resolves.toBe(true);
    });

    test('start() takes the next tasks while one from before stop() is still running', async () => {
        const finish = gate();
        const ran: string[] = [];
        const work = named('work', async (name: string) => {
            ran.push(name);
            if (name === 'long') await finish.opened;
            return name;
        });
        const { extension } = start([work]);
        const long = await work.delay('long');
        await until(() => ran.length === 1);
        const stopping = extension.stop(20_000);
        extension.start();
        await expect((await work.delay('during')).get(patience)).resolves.toBe('during');
        finish.open();
        await expect(stopping).resolves.toBe(true);
        await expect(long.status()).resolves.toMatchObject({ state: 'success' });
        await expect((await work.delay('after')).get(patience)).resolves.toBe('after');
        expect(ran).toEqual(['long', 'during', 'after']);
    });

    test('stop() comes to an end while a worker is only just starting', async () => {
        const { extension } = open([named('work', () => null)]);
        for (let i = 0; i < 5; i++) {
            extension.start();
            await sleep(10 * i);
            const asked = Date.now();
            await expect(extension.stop()).resolves.toBe(true);
            expect(Date.now() - asked).toBeLessThan(2500);
        }
    });

    if (broker.name === 'memory') return;

    test('a process works on the queues in `worker`, and adds to all of them', async () => {
        const ran: string[] = [];
        const create = (where: string) => ['default', 'heavy'].map((queue) => named(`on.${queue}`, () => void ran.push(`${queue} by ${where}`), { queue }));
        const queues = { heavy: {} };
        const web = create('web');
        const { log } = start(web, { queues, worker: 'off' });
        const results = await Promise.all(web.map((task) => task.delay()));
        await sleep(300);
        expect(ran).toEqual([]);
        expect(log.at('Info')).toEqual([expect.stringMatching(/adds tasks and works on none/), expect.stringMatching(/connected to /)]);

        const heavy = start(create('heavy worker'), { queues, worker: 'heavy' });
        await results[1].get(patience);
        await sleep(100);
        expect(ran).toEqual(['heavy by heavy worker']);
        expect(heavy.log.at('Info')[0]).toMatch(/^\[queue\] works on heavy$/);

        start(create('worker'), { queues });
        await results[0].get(patience);
        expect(ran).toEqual(['heavy by heavy worker', 'default by worker']);
    });

    test('a step whose worker comes only when the record of the failure is gone fails all the same', async () => {
        const { sweepMs } = TIMING;
        TIMING.sweepMs = 200;
        const create = () => [named('first', () => Promise.reject(new Error('no'))), named('last', () => 'ran', { queue: 'heavy' })];
        const options = { queues: { heavy: {} }, keep: { failed: '2s' } } as const;
        const [first, last] = create();
        const { extension } = start([first, last], { ...options, worker: 'default' });
        TIMING.sweepMs = sweepMs;
        const result = await chain(first.s(), last.s()).delay();
        const [queue] = await extension.queues();
        const id = `first/${result.id}.p1`;
        await until(async () => (await queue.getJobState(id)) === 'failed');
        await until(async () => !(await queue.getJob(id)));
        await expect(result.status()).resolves.toMatchObject({ state: 'pending' });
        start(create(), { ...options, worker: 'heavy' });
        await expect(result.get(patience)).rejects.toThrow(/ failed: first$/);
    });

    test('a task that this version does not know waits for one that does', async () => {
        const later = named('later', () => 'done');
        open([later]); // the new version, which only adds
        const result = await later.delay();
        const { log, extension } = start([named('other', () => null)]);
        await until(() => log.at('Warn').length > 0);
        expect(log.at('Warn')).toEqual([expect.stringMatching(/there is no task "later" in this version, so it waits for a process that has it/)]);
        await until(async () => (await extension.status()).default.delayed === 1);
        await expect(result.status()).resolves.toMatchObject({ state: 'pending', attempts: 0 });
    });

    describe('a task that no version knows', () => {
        const usual = { ...TIMING };
        afterEach(() => void Object.assign(TIMING, usual));

        test('waits no longer because it has gone back to the queue before', async () => {
            Object.assign(TIMING, { unknownFirstMs: 300, unknownMostMs: 60_000 });
            let running = false;
            const task = named('later', () => 'done');
            open([task]);
            const result = await task.delay();
            for (let n = 0; n < 4; n++) {
                running = false;
                const run = () => ((running = true), new Promise(() => undefined));
                const { extension } = start([named('later', run)]);
                await until(() => running);
                await extension.stop(0);
            }
            const old = start([named('other', () => null)]);
            await until(async () => (await old.extension.status()).default.delayed === 1);
            await old.extension.stop();
            start([named('later', () => 'done')]);
            await expect(result.get({ timeout: '3s' })).resolves.toBe('done');
        });

        test('is given up after a day, and waits for another one if somebody starts it again', async () => {
            Object.assign(TIMING, { unknownFirstMs: 100, unknownMostMs: 200, unknownInAllMs: 1000 });
            const task = named('later', () => 'done');
            open([task]);
            const result = await task.delay();
            const { extension } = start([named('other', () => null)]);
            await expect(result.get(patience)).rejects.toThrow(/ failed: there is no task "later" in any version that is running$/);
            const { enqueuedAt, finishedAt } = (await result.status())!;
            expect(finishedAt!.getTime() - enqueuedAt.getTime()).toBeGreaterThanOrEqual(1000);
            const [queue] = await extension.queues();
            await (await queue.getJob(`later/${result.id}`))!.retry();
            await until(async () => (await extension.status()).default.delayed === 1);

            // That nobody was there for a day does not count, just as before.
            await extension.stop();
            await sleep(1100);
            const { log } = start([named('other', () => null)]);
            await until(() => log.at('Warn').length + log.at('Error').length > 0);
            expect(log.at('Error')).toEqual([]);
            await expect(result.get(patience)).rejects.toThrow(/ failed: there is no task "later" in any version that is running$/);
        });
    });
}
