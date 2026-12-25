import { defineTask } from '../../src';
import type { TaskOptions } from '../../src';
import { PostgresLink } from '../../src/brokers/postgres';
import { RedisLink } from '../../src/brokers/redis';
import { TIMING } from '../../src/timing';
import { gate, sleep, until, workbench } from '../support/brokers';
import type { TestBroker } from '../support/brokers';

const patience = { timeout: '10s' } as const;
const usual = { ...TIMING };

/** The same for what is kept, tried again and counted. */
export function records(broker: TestBroker): void {
    const { open, start } = workbench(broker);
    afterEach(() => void Object.assign(TIMING, usual));
    const named = (name: string, run: TaskOptions<any, any>['run'], options: Partial<TaskOptions<any, any>> = {}) =>
        defineTask<any, any>({ name, run, ...options });

    test('tries again after a failure, and shows it', async () => {
        const attempts: number[] = [];
        const work = named(
            'work',
            (_data, { attempt }) => {
                attempts.push(attempt);
                if (attempt < 3) throw new Error(`busy ${attempt}`);
                return 'ok';
            },
            { retries: 5, retryDelay: '400ms' },
        );
        start([work]);
        const result = await work.delay();
        const between = await until(async () => {
            const status = await result.status();
            return status?.state === 'retry' && status;
        });
        expect(between).toMatchObject({ attempts: 1, error: 'busy 1', result: null, finishedAt: null });
        await expect(result.get(patience)).resolves.toBe('ok');
        expect(attempts).toEqual([1, 2, 3]);
        await expect(result.status()).resolves.toMatchObject({ state: 'success', attempts: 3, error: null });
    });

    test('gives up after the last retry', async () => {
        let ran = 0;
        const work = named('work', () => Promise.reject(new Error(`busy ${++ran}`)), { retries: 2, retryDelay: '20ms' });
        start([work]);
        const result = await work.delay();
        await expect(result.get(patience)).rejects.toThrow(/busy 3/);
        await expect(result.status()).resolves.toMatchObject({ state: 'failure', attempts: 3 });
        await sleep(100);
        expect(ran).toBe(3);
    });

    describe('records', () => {
        test('count as gone after `keep`, and the id can be used again', async () => {
            const ran: string[] = [];
            const work = named('work', (_data, { id }) => { ran.push(id); if (id === 'fails') throw new Error('no'); }); // prettier-ignore
            start([work], { keep: { completed: '2s', failed: '2s' } });
            const check = async (id: string) => {
                await (await work.applyAsync(undefined, { id })).get(patience).catch(() => undefined);
                await expect(work.asyncResult(id).status()).resolves.not.toBeNull();
                await until(async () => !(await work.asyncResult(id).status()), 4000);
                // Many at once, because each of them has to replace the old record.
                await Promise.all(Array.from({ length: 10 }, () => work.applyAsync(undefined, { id })));
                await work.asyncResult(id).get(patience).catch(() => undefined);
            };
            await Promise.all([check('works'), check('fails')]);
            await sleep(100);
            expect(ran.sort()).toEqual(['fails', 'fails', 'works', 'works']);
        });

        test('do not stay after `keep`, although nothing else happens in the queue', async () => {
            TIMING.sweepMs = 200;
            const work = named('work', (_data, { id }) => { if (id === 'fails') throw new Error('no'); }); // prettier-ignore
            const { extension } = start([work], { keep: { completed: '1s', failed: '2s' } });
            for (const id of ['works', 'fails']) await (await work.applyAsync(undefined, { id })).get(patience).catch(() => undefined);
            const [queue] = await extension.queues();
            const kept = async () => (queue ? queue.getJobCountByTypes('completed', 'failed') : (await extension.status()).default.failed);
            expect(await kept()).toBeGreaterThan(0);
            await expect(extension.status()).resolves.toMatchObject({ default: { failed: 1 } });
            await until(async () => (await kept()) === 0, 5000);
            await expect(extension.status()).resolves.toMatchObject({ default: { failed: 0 } });
        });

        test('that have expired may be removed by somebody else at the moment in which the id is used again', async () => {
            let ran = 0;
            const work = named('work', () => void ran++);
            start([work], { keep: { completed: '1s' } });
            const first = await work.applyAsync(undefined, { id: 'x' });
            await until(async () => ran === 1 && !(await first.status()));
            const answers: boolean[] = [];
            const spies = [RedisLink, PostgresLink].map(({ prototype }) => {
                const { remove } = prototype;
                return jest.spyOn(prototype, 'remove').mockImplementationOnce(async function (this: any, ...args) {
                    for (let n = 0; n < 2; n++) answers.push(await remove.apply(this, args));
                    return answers[1];
                });
            });
            await work.applyAsync(undefined, { id: 'x' });
            for (const spy of spies) spy.mockRestore();
            await until(() => ran === 2);
            expect(answers).toEqual(broker.name === 'memory' ? [] : [true, false]);
        });

        test('can be removed with forget(), but only after the end', async () => {
            const finish = gate();
            let ran = 0;
            const work = named('work', () => (ran++, finish.opened));
            start([work]);
            const result = await work.applyAsync(undefined, { id: 'x' });
            await until(() => ran === 1);
            await expect(result.forget()).resolves.toBe(false);
            finish.open();
            await result.get(patience);
            await expect(result.forget()).resolves.toBe(true);
            await expect(result.forget()).resolves.toBe(false);
            await expect(result.status()).resolves.toBeNull();
            await (await work.applyAsync(undefined, { id: 'x' })).get(patience);
            expect(ran).toBe(2);
        });
    });

    test('revoke() removes what has not started', async () => {
        const finish = gate();
        const ran: string[] = [];
        const work = named(
            'work',
            async (name: string) => {
                ran.push(name);
                if (name === 'running') await finish.opened;
                if (name === 'failing') throw new Error('busy');
            },
            { retries: 1, retryDelay: '1h' },
        );
        start([work], { queues: { default: { concurrency: 1 } } });
        const failing = await work.delay('failing');
        await until(async () => (await failing.status())?.state === 'retry');
        const running = await work.delay('running');
        await until(() => ran.length === 2);
        const waiting = await work.delay('waiting');
        const delayed = await work.applyAsync('delayed', { countdown: '1h' });

        await expect(running.revoke()).resolves.toBe(false);
        for (const result of [failing, waiting, delayed]) {
            await expect(result.revoke()).resolves.toBe(true);
            await expect(result.status()).resolves.toBeNull();
            await expect(result.revoke()).resolves.toBe(false);
        }
        finish.open();
        await running.get(patience);
        await expect(running.revoke()).resolves.toBe(false);
        await expect(running.status()).resolves.toMatchObject({ state: 'success' });
        expect(ran).toEqual(['failing', 'running']);
    });

    test('of those who remove a task at the same time only one hears that it was there', async () => {
        const work = named('work', () => null);
        const { extension } = open([work]);
        const result = await work.delay();
        const atOnce = async (ask: () => Promise<boolean>) => (await Promise.all(Array.from({ length: 5 }, ask))).filter(Boolean).length;
        await expect(atOnce(() => result.revoke())).resolves.toBe(1);
        extension.start();
        const next = await work.delay();
        await next.get(patience);
        await expect(atOnce(() => next.forget())).resolves.toBe(1);
    });

    describe('queues', () => {
        test('work on as many tasks at a time as they may, and do not hold each other up', async () => {
            const finish = gate();
            const running: Record<string, number> = { default: 0, heavy: 0 };
            const most: Record<string, number> = { default: 0, heavy: 0 };
            const create = (queue: string) =>
                named(`on.${queue}`, async () => {
                    most[queue] = Math.max(most[queue], ++running[queue]);
                    await finish.opened;
                    running[queue]--;
                }, { queue }); // prettier-ignore
            const tasks = [create('default'), create('heavy')];
            const { extension } = start(tasks, { queues: { default: { concurrency: 3 }, heavy: { concurrency: 1 } } });
            const results = await Promise.all([1, 2, 3, 4, 5].flatMap(() => tasks.map((task) => task.delay())));
            await until(() => running.default === 3 && running.heavy === 1);
            await sleep(100);
            await expect(extension.status()).resolves.toEqual({
                default: { waiting: 2, active: 3, delayed: 0, failed: 0 },
                heavy: { waiting: 4, active: 1, delayed: 0, failed: 0 },
            });
            finish.open();
            for (const result of results) await result.get(patience);
            expect(most).toEqual({ default: 3, heavy: 1 });
        });

        test('count what is delayed and what has failed', async () => {
            const work = named('work', () => Promise.reject(new Error('no')));
            const { extension } = start([work]);
            await (await work.delay()).get(patience).catch(() => undefined);
            await work.applyAsync(undefined, { countdown: '1h' });
            await expect(extension.status()).resolves.toEqual({ default: { waiting: 0, active: 0, delayed: 1, failed: 1 } });
        });

        test('start no more tasks per time than they may', async () => {
            const startedAt: number[] = [];
            const work = named('work', () => void startedAt.push(Date.now()));
            const { extension } = open([work], { queues: { default: { concurrency: 10, rateLimit: { max: 3, per: '1s' } } } });
            for (let i = 0; i < 6; i++) await work.delay();
            extension.start();
            await until(() => startedAt.length === 6);
            const after = startedAt.map((at) => at - startedAt[0]);
            expect(after[3]).toBeGreaterThan(500); // a second, but this computer may be slow to see the first one
            expect(after[5]).toBeLessThan(5000); // that long it would take one at a time
        });

        test('are there for a dashboard', async () => {
            const work = named('work', () => null);
            const { extension } = open([work], { queues: { heavy: {} } });
            const names = (await extension.queues()).map(({ name }) => name.replace(/^[^.]+\./, ''));
            expect(names).toEqual(broker.name === 'memory' ? [] : ['default', 'heavy']);
        });
    });
}
