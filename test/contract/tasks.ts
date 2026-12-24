import { defineTask, ResultError } from '../../src';
import type { TaskContext, TaskOptions } from '../../src';
import { gate, sleep, until, workbench } from '../support/brokers';
import type { TestBroker } from '../support/brokers';

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;
const patience = { timeout: '10s' } as const;

/** What every broker has to do in the same way with single tasks. Only the public API is used. */
export function tasks(broker: TestBroker): void {
    const { open, start } = workbench(broker);
    const named = (name: string, run: TaskOptions<any, any>['run'], options: Partial<TaskOptions<any, any>> = {}) =>
        defineTask<any, any>({ name, run, ...options });

    describe('delay', () => {
        test('runs the task with its data and gives back the result', async () => {
            const contexts: TaskContext[] = [];
            const data = { to: '받는 사람 👍', count: 1.5, list: [null, true, { deep: ['x', ''] }] };
            const echo = named('echo', (received, context) => (contexts.push(context), { received }));
            start([echo]);
            const result = await echo.delay(data);
            await expect(result.get(patience)).resolves.toEqual({ received: data });
            expect(result.id).toMatch(UUID);
            expect(contexts).toHaveLength(1);
            expect(contexts[0]).toMatchObject({ id: result.id, attempt: 1, previous: undefined });
            expect(JSON.parse(JSON.stringify(result))).toEqual({ id: result.id });
        });

        test('works without data and without a result', async () => {
            const received: unknown[] = [];
            const tick = named('tick', (data) => void received.push(data));
            start([tick]);
            await expect((await tick.delay()).get(patience)).resolves.toBeNull();
            expect(received).toEqual([undefined]);
        });

        test('takes the data as it is at that moment', async () => {
            const echo = named('echo', (data) => data);
            const { extension } = open([echo]);
            const data = { list: [1] };
            const result = await echo.delay(data);
            data.list.push(2);
            extension.start();
            await expect(result.get(patience)).resolves.toEqual({ list: [1] });
        });

        test('refuses data that JSON would change, and adds nothing', async () => {
            const echo = named('echo', (data) => data);
            const { extension } = open([echo]);
            await expect(echo.delay({ when: new Date() })).rejects.toThrow(/^\[queue\] echo: data\.when is a Date/);
            await expect(echo.delay(null)).rejects.toThrow(/^\[queue\] echo: data is null; leave it out/);
            await expect(extension.status()).resolves.toMatchObject({ default: { waiting: 0 } });
        });

        test('a task that is not in use says where to list it', async () => {
            const lost = named('lost', () => null);
            const said = /^\[queue\] the task "lost" is not in use: list it in queue\(\{ tasks: \[…\] \}\) in src\/app\/extensions\/queue\.ts$/;
            await expect(lost.delay()).rejects.toThrow(said);
            await expect(lost.asyncResult('x').status()).rejects.toThrow(said);
        });
    });

    test('one worker takes the tasks of a queue in their order', async () => {
        const seen: number[] = [];
        const note = named('note', (n: number) => void seen.push(n));
        const { extension } = open([note], { queues: { default: { concurrency: 1 } } });
        for (const n of [1, 2, 3, 4, 5]) await note.delay(n);
        await sleep(100);
        expect(seen).toEqual([]); // nothing runs before start()
        extension.start();
        await until(() => seen.length === 5);
        expect(seen).toEqual([1, 2, 3, 4, 5]);
    });

    describe('applyAsync', () => {
        test('a countdown and an eta wait, an eta in the past does not', async () => {
            const lateMs: Record<string, number> = {};
            const note = named('note', ({ name, due }) => void (lateMs[name] = Date.now() - due));
            start([note]);
            const due = Date.now() + 700;
            await note.applyAsync({ name: 'countdown', due }, { countdown: '700ms' });
            await note.applyAsync({ name: 'eta', due }, { eta: new Date(due) });
            const past = await note.applyAsync({ name: 'past', due: Date.now() }, { eta: new Date(0) });
            await past.get(patience);
            expect(Object.keys(lateMs)).toEqual(['past']);
            await until(() => Object.keys(lateMs).length === 3);
            for (const name of ['countdown', 'eta']) {
                expect(lateMs[name]).toBeGreaterThanOrEqual(-20); // the clock of a timer is not that of Date
                expect(lateMs[name]).toBeLessThan(1000);
            }
        });

        test.each<[string, object, RegExp]>([
            ['both', { countdown: '1s', eta: new Date() }, /set `countdown` or `eta`, not both/],
            ['a countdown in seconds', { countdown: 10 }, /countdown 10 would be milliseconds; write '10s' or '10ms'/],
            ['a negative countdown', { countdown: -1 }, /countdown must be a duration/],
            ['an eta that is not a Date', { eta: '2026-12-31' }, /eta must be a valid Date, got '2026-12-31'/],
            ['an invalid Date', { eta: new Date('x') }, /eta must be a valid Date/],
            ['more than ten years', { countdown: '4000d' }, /at most 10 years/],
            ['an empty id', { id: '' }, /id must be text of 1 to 200 characters, got ''/],
            ['a number as the id', { id: 42 }, /id must be text of 1 to 200 characters, got 42/],
            ['an endless id', { id: 'x'.repeat(201) }, /id must be text of 1 to 200 characters/],
            ['half an emoji as the id', { id: '👍'.slice(0, 1) }, /id contains half of a character/],
        ])('refuses %s', async (_what, options, message) => {
            const note = named('note', () => null);
            open([note]);
            await expect(note.applyAsync(1, options)).rejects.toThrow(message);
        });

        test('an id is added once, wherever it comes from, as long as its record is kept', async () => {
            const ran: string[] = [];
            const create = () => named('note', (from: string) => void ran.push(from));
            const here = create();
            start([here]);
            const there = broker.name === 'memory' ? here : create(); // two memories cannot see each other
            if (there !== here) open([there]);
            const added = await Promise.all(
                Array.from({ length: 60 }, (_, i) => (i % 2 ? here : there).applyAsync(`server ${i % 2}`, { id: 'daily' })),
            );
            await added[0].get(patience);
            await there.applyAsync('later', { id: 'daily' });
            await sleep(200);
            expect(ran).toHaveLength(1);
            expect(new Set(added.map(({ id }) => id))).toEqual(new Set(['daily']));
        });

        test('takes any text as an id, and the same one for another task', async () => {
            const ran: string[] = [];
            const [a, b] = ['a', 'b'].map((name) => named(name, (_data, { id }) => void ran.push(`${name} ${id}`)));
            start([a, b]);
            const ids = ['42', 'order:42', 'a:b:c', '주문/1 %20?', '0', 'x.0', 'x.p', '../..'];
            for (const id of ids) {
                await (await a.applyAsync(undefined, { id })).get(patience);
                await expect(a.asyncResult(id).status()).resolves.toMatchObject({ state: 'success' });
                await expect(b.asyncResult(id).status()).resolves.toBeNull();
            }
            await (await b.applyAsync(undefined, { id: '42' })).get(patience);
            expect(ran).toEqual([...ids.map((id) => `a ${id}`), 'b 42']);
        });
    });

    describe('status and get', () => {
        test('follow a task from the first to the last moment', async () => {
            const [started, finish] = [gate(), gate()];
            const work = named('work', async (_data, { progress }) => {
                await progress({ percent: 40 });
                started.open();
                await finish.opened;
                return ['done'];
            });
            const { extension } = open([work]);
            const before = Date.now();
            const { id } = await work.delay();
            const result = work.asyncResult(id);
            const waiting = (await result.status())!;
            expect(waiting).toEqual({
                state: 'pending', attempts: 0, progress: 0, result: null, error: null,
                enqueuedAt: expect.any(Date), startedAt: null, finishedAt: null,
            }); // prettier-ignore
            expect(Math.abs(waiting.enqueuedAt.getTime() - before)).toBeLessThan(1000);

            extension.start();
            await started.opened;
            const running = (await result.status())!;
            expect(running).toMatchObject({ state: 'started', attempts: 1, progress: { percent: 40 }, result: null, finishedAt: null });
            expect(running.startedAt!.getTime()).toBeGreaterThanOrEqual(before);

            finish.open();
            await expect(result.get(patience)).resolves.toEqual(['done']);
            const ended = (await result.status())!;
            expect(ended).toMatchObject({ state: 'success', attempts: 1, result: ['done'], error: null });
            expect(ended.finishedAt!.getTime()).toBeGreaterThanOrEqual(ended.startedAt!.getTime());
        });

        test('a failure keeps its reason', async () => {
            const work = named('work', () => Promise.reject(new TypeError('no such host')));
            const { log } = start([work]);
            const result = await work.delay();
            const error = await result.get(patience).catch((reason) => reason);
            expect(error).toBeInstanceOf(ResultError);
            expect(error).toMatchObject({ reason: 'failure', taskId: result.id, message: `[queue] work (${result.id}) failed: no such host` });
            await expect(result.status()).resolves.toMatchObject({ state: 'failure', attempts: 1, result: null, error: 'no such host' });
            expect(log.at('Error')).toHaveLength(1);
        });

        test('a reason that not every broker could store does not get in the way', async () => {
            const work = named('work', () => Promise.reject(new Error(`bad byte \0 and ${'👍'.slice(0, 1)} ${'x'.repeat(100_000)}`)));
            start([work]);
            const result = await work.delay();
            await expect(result.get(patience)).rejects.toThrow(/bad byte/);
            const { error, attempts } = (await result.status())!;
            expect(error!.length).toBeLessThan(5000);
            expect(attempts).toBe(1);
        });

        test('there is no status for an id that does not exist or could not', async () => {
            const work = named('work', () => null);
            open([work]);
            for (const id of ['nobody', '', 'x'.repeat(5000), '\0', '👍'.slice(0, 1), undefined, { $gt: '' }]) {
                await expect(work.asyncResult(id as string).status()).resolves.toBeNull();
            }
            await expect(work.asyncResult('nobody').get(patience)).rejects.toMatchObject({ reason: 'unknown' });
        });

        test('get gives up after its timeout, and the task goes on', async () => {
            const finish = gate();
            const work = named('work', () => finish.opened.then(() => 'done'));
            start([work]);
            const result = await work.delay();
            const asked = Date.now();
            await expect(result.get({ timeout: '300ms' })).rejects.toMatchObject({ reason: 'timeout', message: expect.stringMatching(/has not ended after 300ms/) });
            expect(Date.now() - asked).toBeLessThan(2000);
            finish.open();
            await expect(result.get(patience)).resolves.toBe('done');
            await expect(result.get(undefined as any)).rejects.toThrow(/get\(\) needs a timeout/);
        });
    });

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
            let ran = 0;
            const work = named('work', ({ fail }) => { ran++; if (fail) throw new Error('no'); }); // prettier-ignore
            start([work], { keep: { completed: '1s', failed: '1s' } });
            for (const fail of [false, true]) {
                ran = 0;
                const id = `daily ${fail}`;
                await (await work.applyAsync({ fail }, { id })).get(patience).catch(() => undefined);
                await expect(work.asyncResult(id).status()).resolves.not.toBeNull();
                await sleep(1100);
                await expect(work.asyncResult(id).status()).resolves.toBeNull();
                // Many at once, because each of them has to replace the old record.
                await Promise.all(Array.from({ length: 10 }, () => work.applyAsync({ fail }, { id })));
                await work.asyncResult(id).get(patience).catch(() => undefined);
                await sleep(100);
                expect(ran).toBe(2);
            }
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
            for (let i = 0; i < 7; i++) await work.delay();
            extension.start();
            await until(() => startedAt.length === 7);
            const second = startedAt.map((at) => Math.round((at - startedAt[0]) / 1000));
            expect(second).toEqual([0, 0, 0, 1, 1, 1, 2]);
        });

        test('are there for a dashboard', async () => {
            const work = named('work', () => null);
            const { extension } = open([work], { queues: { heavy: {} } });
            const names = (await extension.queues()).map(({ name }) => name.replace(/^[^.]+\./, ''));
            expect(names).toEqual(broker.name === 'memory' ? [] : ['default', 'heavy']);
        });
    });
}
