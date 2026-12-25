import { defineTask, ResultError } from '../../src';
import type { TaskContext, TaskOptions } from '../../src';
import { gate, sleep, until, workbench } from '../support/brokers';
import type { TestBroker } from '../support/brokers';
import { init } from '../support/log';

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

        test('every kind of value arrives as it is, and comes back as it is', async () => {
            const echo = named('echo', (data) => data);
            start([echo]);
            for (const value of [{}, [], '', 'text', 0, -1.5, false, true, [null], { a: null }, '한글 👍 "\\\n']) {
                await expect((await echo.delay(value)).get(patience)).resolves.toEqual(value);
            }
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
            const due = Date.now() + 1500;
            await note.applyAsync({ name: 'countdown', due }, { countdown: '1500ms' });
            await note.applyAsync({ name: 'eta', due }, { eta: new Date(due) });
            await note.applyAsync({ name: 'past', due }, { eta: new Date(0) });
            await until(() => Object.keys(lateMs).length === 3);
            expect(Object.keys(lateMs)[0]).toBe('past');
            expect(lateMs.past).toBeLessThan(0);
            for (const name of ['countdown', 'eta']) {
                expect(lateMs[name]).toBeGreaterThanOrEqual(-20); // the clock of a timer is not that of Date
                expect(lateMs[name]).toBeLessThan(3000);
            }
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
            const after = Date.now();
            const result = work.asyncResult(id);
            const waiting = (await result.status())!;
            expect(waiting).toEqual({
                state: 'pending', attempts: 0, progress: 0, result: null, error: null,
                enqueuedAt: expect.any(Date), startedAt: null, finishedAt: null,
            }); // prettier-ignore
            expect(waiting.enqueuedAt.getTime()).toBeGreaterThanOrEqual(before);
            expect(waiting.enqueuedAt.getTime()).toBeLessThanOrEqual(after);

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

        test('an error without a message is known by its code', async () => {
            const refused = Object.assign(new AggregateError([]), { code: 'ECONNREFUSED' }); // what Node makes of a host with two addresses
            const work = named('work', () => Promise.reject(refused), { retries: 1, retryDelay: '100ms' });
            start([work]);
            const result = await work.delay();
            await expect(result.get(patience)).rejects.toThrow(/failed: ECONNREFUSED$/);
            await expect(result.status()).resolves.toMatchObject({ attempts: 2, error: 'ECONNREFUSED' });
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

        test.each(['bullmq:rateLimitExceeded', 'WaitingError', 'UnrecoverableError'])('an error may also be called %s', async (text) => {
            let ran = 0;
            const run = () => {
                ran++;
                throw Object.assign(new Error(text), { name: text });
            };
            const work = named('work', run, { retries: 1, retryDelay: '100ms' });
            start([work]);
            const result = await work.delay();
            await expect(result.get(patience)).rejects.toMatchObject({ reason: 'failure', message: expect.stringMatching(text) });
            await expect(result.status()).resolves.toMatchObject({ state: 'failure', attempts: 2, error: expect.stringMatching(text) });
            expect(ran).toBe(2);
        });

        test('there is no status for an id that does not exist or could not', async () => {
            const work = named('work', () => null);
            open([work]);
            for (const id of ['nobody', '', 'x'.repeat(5000), '\0', 'a\nb', '👍'.slice(0, 1), undefined, { $gt: '' }]) {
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

    test('a logger that throws disturbs neither the tasks nor the end', async () => {
        const silent = (['info', 'warn', 'error'] as const).map((name) => jest.spyOn(console, name).mockImplementation());
        const broken = () => {
            throw new Error('no space left on device');
        };
        const work = named('work', (reason: string) => (reason ? Promise.reject(new Error(reason)) : 'done'));
        const { extension } = open([work]);
        init(extension, { Debug: broken, Info: broken, Warn: broken, Error: broken } as any);
        extension.start();
        await expect((await work.delay('')).get(patience)).resolves.toBe('done');
        await expect((await work.delay('no')).get(patience)).rejects.toThrow(/ failed: no$/);
        await expect(extension.stop()).resolves.toBe(true);
        for (const spy of silent) spy.mockRestore();
    });
}
