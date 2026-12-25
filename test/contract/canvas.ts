import { chain, chord, defineTask, group } from '../../src';
import type { Signature, TaskOptions } from '../../src';
import { TIMING } from '../../src/timing';
import { gate, sleep, until, workbench } from '../support/brokers';
import type { TestBroker } from '../support/brokers';

const { sweepMs } = TIMING;
const UUID = '[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}';
const patience = { timeout: '10s' } as const;

/** The same for tasks that wait for each other. */
export function canvas(broker: TestBroker): void {
    const { open, start, namespace } = workbench(broker);
    afterEach(() => void (TIMING.sweepMs = sweepMs));
    const named = (name: string, run: TaskOptions<any, any>['run'], options: Partial<TaskOptions<any, any>> = {}) =>
        defineTask<any, any>({ name, run, ...options });

    describe('chain', () => {
        test('passes each result on, from queue to queue', async () => {
            const previous: unknown[] = [];
            const download = named('download', ({ url }, context) => (previous.push(context.previous), `file of ${url}`));
            const resize = named('resize', ({ width }, context) => (previous.push(context.previous), { width }), { queue: 'heavy' });
            const upload = named('upload', (_data, context) => (previous.push(context.previous), 'uploaded'), { queue: 'slow' });
            const { extension } = open([download, resize, upload], { queues: { heavy: {}, slow: {} } });

            const result = await chain(download.s({ url: 'a' }), resize.s({ width: 200 }), upload.s()).delay();
            expect(result.id).toMatch(new RegExp(`^${UUID}$`));
            await expect(result.status()).resolves.toMatchObject({ state: 'pending', attempts: 0, progress: { done: 0, failed: 0, total: 1 } });
            await expect(extension.status()).resolves.toMatchObject({ default: { waiting: 1 }, heavy: { waiting: 0 }, slow: { waiting: 0 } });

            extension.start();
            await expect(result.get(patience)).resolves.toBe('uploaded');
            expect(previous).toEqual([undefined, 'file of a', { width: 200 }]);
            await expect(upload.asyncResult(result.id).status()).resolves.toMatchObject({ state: 'success', attempts: 1, progress: 0 });
        });

        test('a step without a result passes on null, and a step that is tried again gets the same as before', async () => {
            const previous: unknown[] = [];
            const quiet = named('quiet', () => undefined);
            const work = named(
                'work',
                (_data, context) => {
                    previous.push(context.previous);
                    if (context.attempt === 1) throw new Error('busy');
                    return 1;
                },
                { retries: 1, retryDelay: '20ms' },
            );
            start([quiet, work]);
            const result = await chain(quiet.s(), work.s(), work.s()).delay();
            await expect(result.get(patience)).resolves.toBe(1);
            expect(previous).toEqual([null, null, 1, 1]);
        });

        test('ends at the first failure, and the last step says which one that was', async () => {
            const ran: string[] = [];
            const download = named('download', () => Promise.reject(new Error('no such host')));
            const work = named('work', (n) => void ran.push(n));
            const { log } = start([download, work], { queues: { heavy: {} } });
            const result = await chain(download.s(), work.s('second'), work.s('third')).delay();
            await expect(result.get(patience)).rejects.toThrow(`[queue] work (${result.id}) failed: download: no such host`);
            await expect(result.status()).resolves.toMatchObject({
                state: 'failure', attempts: 0, error: 'download: no such host', startedAt: null, finishedAt: expect.any(Date),
            }); // prettier-ignore
            expect(ran).toEqual([]);
            expect(log.at('Error')).toHaveLength(1);
            const notRun = log.at('Warn');
            expect(notRun).toHaveLength(2);
            for (const line of notRun) expect(line).toMatch(/^\[queue\] work \(.+\): not run, because a step before it failed: download: no such host$/);
        });

        test('of five hundred steps', async () => {
            const count = named('count', (_data, { previous }) => ((previous as number) ?? 0) + 1);
            start([count]);
            const result = await chain(...Array.from({ length: 500 }, () => count.s())).delay();
            await expect(result.get({ timeout: '25s' })).resolves.toBe(500);
        });

        test('can begin with a group or a chord, and hold other chains', async () => {
            const one = named('one', (n: number) => n);
            const sum = named('sum', (_data, { previous }) => [previous].flat().reduce((a: any, b: any) => a + b, 0));
            const add = named('add', (n: number, { previous }) => (previous as number) + n);
            start([one, sum, add]);
            const members = [one.s(1), one.s(2), one.s(3)];
            await expect((await chain(group(members), sum.s()).delay()).get(patience)).resolves.toBe(6);
            await expect((await chain(chord(members, sum.s()), add.s(10)).delay()).get(patience)).resolves.toBe(16);
            await expect((await chain(one.s(1), chain(add.s(1), add.s(10)), add.s(100)).delay()).get(patience)).resolves.toBe(112);
        });
    });

    describe('group', () => {
        test('collects the results in its own order, and shows how far it is', async () => {
            const gates = [gate(), gate(), gate()];
            const page = named('page', async (n: number) => (await gates[n].opened, `page ${n}`));
            start([page]);
            const result = await group([0, 1, 2].map((n) => page.s(n))).delay();
            expect(result.id).toMatch(new RegExp(`^default\\.${UUID}$`));
            const again = group.asyncResult(result.id);
            await expect(again.status()).resolves.toMatchObject({ state: 'pending', progress: { done: 0, failed: 0, total: 3 }, result: null });
            gates[2].open();
            await until(async () => ((await again.status())!.progress as any).done === 1);
            gates[1].open();
            gates[0].open();
            await expect(again.get(patience)).resolves.toEqual(['page 0', 'page 1', 'page 2']);
            await expect(again.status()).resolves.toMatchObject({
                state: 'success', progress: { done: 3, failed: 0, total: 3 }, result: ['page 0', 'page 1', 'page 2'], error: null,
            }); // prettier-ignore
        });

        test('can be found by its id, whichever queue() of the process it is in', async () => {
            const [first, second] = ['first', 'second'].map((name) => named(name, (n: number) => `${name} ${n}`));
            start([first]);
            start([second], { namespace: `${namespace()}-other` });
            for (const [task, result] of [[first, 'first 1'], [second, 'second 1']] as const) {
                const { id } = await group([task.s(1)]).delay();
                const found = group.asyncResult(id);
                await expect(found.get(patience)).resolves.toEqual([result]);
                await expect(found.revoke()).resolves.toBe(false);
                await expect(group.asyncResult(id).forget()).resolves.toBe(true);
                await expect(found.status()).resolves.toBeNull();
                await expect(group.asyncResult(id).status()).resolves.toBeNull();
            }
        });

        test('waits for all of them, and then says how many failed and why', async () => {
            const slow = gate();
            const page = named('page', async (n: number) => {
                if (n === 0) await slow.opened;
                if (n > 1) throw new Error(`no paper ${n}`);
                return n;
            });
            start([page]);
            const result = await group([0, 1, 2, 3].map((n) => page.s(n))).delay();
            await until(async () => {
                const { done, failed } = (await result.status())!.progress as any;
                return done === 1 && failed === 2;
            });
            await sleep(100);
            await expect(result.status()).resolves.toMatchObject({ state: 'pending', progress: { done: 1, failed: 2, total: 4 } });
            slow.open();
            await expect(result.get(patience)).rejects.toThrow(/ failed: 2 of 4 tasks failed: page: no paper 2; page: no paper 3$/);
            await expect(result.status()).resolves.toMatchObject({ state: 'failure', progress: { done: 2, failed: 2, total: 4 } });
        });

        test('without members it succeeds at once', async () => {
            start([named('work', () => null)]);
            const result = await group([]).delay();
            await expect(result.get(patience)).resolves.toEqual([]);
            await expect(result.status()).resolves.toMatchObject({ state: 'success', progress: { done: 0, failed: 0, total: 0 } });
        });

        test('can hold chains, chords and groups', async () => {
            const one = named('one', (n: number) => n);
            const double = named('double', (_data, { previous }) => [previous].flat().map((n: any) => 2 * n), { queue: 'heavy' });
            const fail = named('fail', () => Promise.reject(new Error('no')));
            start([one, double, fail], { queues: { heavy: {} } });
            const nested = [chain(one.s(1), double.s()), group([one.s(2), group([one.s(3)])]), chord([one.s(4), one.s(5)], double.s()), group([])];
            await expect((await group(nested).delay()).get(patience)).resolves.toEqual([[2], [2, [3]], [8, 10], []]);

            const failing = await group([chain(fail.s(), one.s(1)), group([fail.s(), one.s(2)])]).delay();
            await expect(failing.get(patience)).rejects.toThrow(/ failed: 2 of 2 tasks failed: fail: no; 1 of 2 tasks failed: fail: no$/);
        });

        test('of many', async () => {
            const square = named('square', (n: number) => n * n);
            start([square], { queues: { default: { concurrency: 50 } } });
            const numbers = Array.from({ length: 300 }, (_, n) => n);
            const result = await group(numbers.map((n) => square.s(n))).delay();
            await expect(result.get({ timeout: '25s' })).resolves.toEqual(numbers.map((n) => n * n));
        });
    });

    describe('chord', () => {
        test('gives the last task all results as a list, also a single one and none', async () => {
            const page = named('page', (n: number) => `page ${n}`);
            const merge = named('merge', (name, { previous }) => ({ name, previous }), { queue: 'heavy' });
            start([page, merge], { queues: { heavy: {} } });
            for (const count of [12, 1, 0]) {
                const numbers = Array.from({ length: count }, (_, n) => n);
                const result = await chord(numbers.map((n) => page.s(n)), merge.s('book')).delay(); // prettier-ignore
                await expect(result.get(patience)).resolves.toEqual({ name: 'book', previous: numbers.map((n) => `page ${n}`) });
                await expect(merge.asyncResult(result.id).status()).resolves.toMatchObject({ state: 'success' });
            }
        });

        test('fails as soon as one of them has failed', async () => {
            const slow = gate();
            const ran: string[] = [];
            const page = named('page', async (n: number) => {
                if (n === 1) throw new Error('no paper');
                await slow.opened;
                ran.push(`page ${n}`);
            });
            const merge = named('merge', () => void ran.push('merge'));
            start([page, merge]);
            const result = await chord([page.s(0), page.s(1)], merge.s()).delay();
            await expect(result.get(patience)).rejects.toThrow(/failed: page: no paper$/);
            expect(ran).toEqual([]);
            slow.open();
            await until(() => ran.length > 0);
            await sleep(100);
            expect(ran).toEqual(['page 0']); // it had been started, and may end
        });

        test('its last task can be a chain, and its tasks can be chains', async () => {
            const one = named('one', (n: number) => n);
            const add = named('add', (n: number, { previous }) => [previous].flat().reduce((a: any, b: any) => a + b, n));
            start([one, add]);
            const result = await chord([chain(one.s(1), add.s(1)), one.s(3)], chain(add.s(10), add.s(100))).delay();
            await expect(result.get(patience)).resolves.toBe(115);
        });
    });

    test.each(['another task ends', 'nothing else happens'])('a step that waits longer than results are kept still gets them when %s', async (what) => {
        const alone = what !== 'another task ends';
        TIMING.sweepMs = alone ? 200 : sweepMs;
        const slow = gate();
        const quick = named('quick', (n: number) => n);
        const wait = named('wait', () => slow.opened.then(() => 'slow'));
        const { extension } = start([quick, wait], { keep: { completed: '1s' } });
        const result = await group([quick.s(1), wait.s()]).delay();
        await until(async () => ((await result.status())!.progress as any).done === 1);
        await sleep(1100);
        if (!alone) await (await quick.delay(2)).get(patience);
        const [queue] = await extension.queues();
        if (queue) await until(async () => !(await queue.getJob(`quick/${result.id}.0`)));
        await expect(quick.asyncResult(`${result.id}.0`).status()).resolves.toBeNull();
        await expect(result.status()).resolves.toMatchObject({ progress: { done: 1, failed: 0, total: 2 } });
        slow.open();
        await expect(result.get(patience)).resolves.toEqual([1, 'slow']);
    });

    describe('can only be removed as a whole', () => {
        test('before anything runs', async () => {
            const ran: string[] = [];
            const work = named('work', (name) => void ran.push(name));
            const { extension } = open([work]);
            const pair = await chain(work.s('a'), work.s('b')).delay();
            const both = await group([work.s('c'), chain(work.s('d'), work.s('e'))]).delay();
            for (const step of [`${both.id}.0`, `${both.id}.1`]) {
                await expect(work.asyncResult(step).status()).resolves.toMatchObject({ state: 'pending' });
                await expect(work.asyncResult(step).revoke()).rejects.toThrow(/is a step of a chain or a group, which can only be removed as a whole/);
                await expect(work.asyncResult(step).forget()).rejects.toThrow(/can only be removed as a whole/);
            }
            await expect(pair.forget()).resolves.toBe(false);
            await expect(pair.revoke()).resolves.toBe(true);
            await expect(both.revoke()).resolves.toBe(true);
            await expect(both.revoke()).resolves.toBe(false);
            await expect(work.asyncResult(`${both.id}.0`).status()).resolves.toBeNull();
            extension.start();
            await (await work.delay('f')).get(patience);
            expect(ran).toEqual(['f']);
        });

        test('not while one of them is running', async () => {
            const finish = gate();
            const ran: string[] = [];
            const work = named('work', async (name) => {
                ran.push(name);
                await finish.opened;
                return name;
            });
            start([work], { queues: { default: { concurrency: 1 } } });
            const result = await group([work.s('a'), work.s('b')]).delay();
            await until(() => ran.length === 1);
            await expect(result.revoke()).resolves.toBe(false);
            finish.open();
            await expect(result.get(patience)).resolves.toEqual(['a', 'b']);
        });

        describe('a chord that has failed', () => {
            const ran: string[] = [];
            const [fail, last] = [() => Promise.reject(new Error('no')), () => null].map((run, n) => named(`heavy.${n}`, run, { queue: 'heavy' }));
            const busy = (queue: string) => {
                const { open: finish, opened } = gate();
                return { finish, task: named(`busy.${queue}`, (name) => (ran.push(name), opened), { queue }) };
            };
            const options = { queues: { default: { concurrency: 1 }, other: { concurrency: 1 }, heavy: {} } };
            beforeEach(() => void (ran.length = 0));

            test.each([
                ['wait', 'itself', (one: Signature<any>) => one],
                ['run', 'itself', (one: Signature<any>) => one],
                ['wait', 'in a group', (one: Signature<any>) => group([one])],
                ['run', 'in a group', (one: Signature<any>) => group([one])],
            ] as const)('keeps its record as long as others in it still %s (%s)', async (others, _where, wrap) => {
                const { task, finish } = busy('default');
                start([task, fail, last], options);
                const before = others === 'wait' ? ['stranger'] : [];
                for (const name of before) await task.delay(name); // it takes the only place
                const result = await wrap(chord([task.s('a'), task.s('b'), fail.s()], last.s())).delay();
                await until(() => ran.length === 1);
                await expect(result.get(patience)).rejects.toThrow(/no$/);
                await expect(result.forget()).resolves.toBe(false);
                finish();
                await until(() => result.forget());
                await expect(result.status()).resolves.toBeNull();
                expect(ran.sort()).toEqual(['a', 'b', ...before]);
            });

            test('cannot be revoked with the group it is in while others in it still run', async () => {
                const [first, other] = [busy('default'), busy('other')];
                start([first.task, other.task, fail, last], options);
                await other.task.delay('stranger'); // it takes the only place
                const result = await group([chord([first.task.s('a'), fail.s()], last.s()), other.task.s('b')]).delay();
                await until(async () => (await last.asyncResult(`${result.id}.0`).status())?.state === 'failure');
                await until(() => ran.length === 2);
                await expect(result.revoke()).resolves.toBe(false);
                first.finish();
                await until(() => result.revoke());
                other.finish();
                await (await other.task.delay('c')).get(patience);
                expect(ran.sort()).toEqual(['a', 'c', 'stranger']);
            });
        });

        test('after the end, with all records', async () => {
            const work = named('work', (name) => name);
            start([work]);
            const result = await group([work.s('a'), work.s('b')]).delay();
            await result.get(patience);
            await expect(work.asyncResult(`${result.id}.0`).status()).resolves.toMatchObject({ state: 'success', result: 'a' });
            await expect(result.revoke()).resolves.toBe(false);
            await expect(result.forget()).resolves.toBe(true);
            await expect(result.status()).resolves.toBeNull();
            await expect(work.asyncResult(`${result.id}.0`).status()).resolves.toBeNull();
        });
    });
}
