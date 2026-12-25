import { inspect } from 'util';
import { BrokerError, defineTask, group, queue } from '../../src';
import type { QueueExtension } from '../../src';
import { TIMING } from '../../src/timing';
import { breakable, impatiently, recorder } from '../support/breakable';
import { gate, sleep, until } from '../support/brokers';
import type { TestBroker } from '../support/brokers';
import { init, printed } from '../support/log';

const patience = { timeout: '15s' } as const;
const usual = { ...TIMING };

/** What happens while the broker is away. */
export function outages(broker: TestBroker): void {
    const { open, start, line } = breakable(broker);

    test('nobody waits longer than 5 seconds, and what ends is recorded when the broker is back', async () => {
        const finish = gate();
        const { work, ran } = recorder({ retries: 3, retryDelay: '1s' }, { long: finish.opened });
        const { extension, log } = start([work], { broker: line.url });
        const long = await work.delay('long');
        await until(() => ran.length === 1);
        await line.proxy.down();
        await until(() => log.at('Error').length > 0); // before that nobody can know whether something has arrived
        finish.open();

        const asked = Date.now();
        const answers = await Promise.allSettled([work.delay('refused'), long.status(), extension.status(), long.forget()]);
        const took = Date.now() - asked;
        expect(took).toBeGreaterThan(4500);
        expect(took).toBeLessThan(7000);
        const errors = answers.map((answer) => (answer as PromiseRejectedResult).reason as BrokerError);
        for (const error of errors) {
            expect(error).toBeInstanceOf(BrokerError);
            expect(error.maybeAdded).toBe(false);
        }
        expect(errors.map(({ message }) => message)).toEqual([
            expect.stringMatching(/^\[queue\] work \(.+\) was not added: .+ cannot be reached \(.+\)$/),
            expect.stringMatching(/^\[queue\] the status of work \(.+\) is not available: .+ cannot be reached/),
            expect.stringMatching(/^\[queue\] the tasks cannot be counted: .+ cannot be reached/),
            expect.stringMatching(/^\[queue\] work \(.+\) was not removed: .+ cannot be reached/),
        ]);

        await line.proxy.up();
        await expect(long.get(patience)).resolves.toBe('did long');
        await expect((await work.delay('next')).get(patience)).resolves.toBe('did next');
        await sleep(500);
        expect(ran).toEqual(['long', 'next']); // 'refused' has not come in later
        expect(log.at('Error')).toEqual([expect.stringMatching(`${new URL(line.url).host}.* cannot be reached or does not work, trying again: .+`)]);
        expect(log.at('Info').filter((message) => /works again/.test(message))).toHaveLength(1);
    });

    test('a group can be found while the broker of another queue() is away', async () => {
        const { work } = recorder();
        start([work]);
        const all = await group([work.s('it')]).delay();
        await expect(all.get(patience)).resolves.toEqual(['did it']);
        await line.proxy.down();
        open([recorder().work], { broker: line.url });
        const asked = Date.now();
        await expect(group.asyncResult(all.id).status()).resolves.toMatchObject({ state: 'success' });
        expect(Date.now() - asked).toBeLessThan(1000);
        // It could be in the other one.
        await expect(impatiently(() => group.asyncResult(`${all.id}0`).status())).rejects.toThrow(/ is not available: .+ cannot be reached/);
        await line.proxy.up();
    });

    test('a worker that BullMQ refuses to make is made later, and leaves no connection open', async () => {
        const { stalledCheckMs } = TIMING;
        TIMING.stalledCheckMs = 0;
        const { work } = recorder();
        const { extension, log } = start([work], { broker: line.url });
        await until(() => log.at('Error').length > 0);
        expect(log.at('Error')).toEqual([expect.stringMatching(/ trying again: stalledInterval must be greater than 0$/)]);
        TIMING.stalledCheckMs = stalledCheckMs;
        await expect((await work.delay('it')).get(patience)).resolves.toBe('did it');
        await extension.stop();
        await until(() => line.proxy.connections <= 1); // the one for adding stays
    });

    test('a task that reports its progress goes on while the broker is away', async () => {
        TIMING.callMs = 1000;
        const seen: string[] = [];
        const away = gate();
        const work = defineTask<any, any>({
            name: 'work',
            timeout: '20s',
            run: async (_data, { progress }) => {
                seen.push('started');
                await away.opened;
                for (let percent = 1; percent <= 50; percent++) await progress(percent);
                seen.push('reported');
                return 'done';
            },
        });
        const { log } = start([work], { broker: line.url });
        const result = await work.delay();
        await until(() => seen.length === 1);
        await line.proxy.down();
        await until(() => log.at('Error').length > 0);
        away.open();
        await until(() => seen.length === 2, 5000);
        await line.proxy.up();
        await expect(result.get(patience)).resolves.toBe('done');
        await expect(result.status()).resolves.toMatchObject({ attempts: 1 });
        expect(seen).toEqual(['started', 'reported']);
    });

    test('a process that starts before its broker waits for it', async () => {
        await line.proxy.down();
        const { work, ran } = recorder();
        const { log } = start([work], { broker: line.url });
        await expect(impatiently(() => work.delay('too early'))).rejects.toMatchObject({ name: 'BrokerError', maybeAdded: false });
        expect(log.at('Error')).toEqual([expect.stringMatching(/cannot be reached or does not work, trying again: .*ECONNREFUSED/)]);
        await line.proxy.up();
        await expect((await work.delay('in time')).get(patience)).resolves.toBe('did in time');
        await sleep(300);
        expect(ran).toEqual(['in time']);
        expect(log.at('Info')).toContainEqual(expect.stringMatching(/connected to /));
    });

    test('the longer a broker is not there at the start, the rarer it is tried, unless somebody waits for it', async () => {
        TIMING.recordAgainMs = 400;
        line.proxy.refuse(true);
        const { work } = recorder();
        start([work], { broker: line.url });
        await sleep(3200);
        expect(line.proxy.attempts).toBeGreaterThanOrEqual(3);
        expect(line.proxy.attempts).toBeLessThanOrEqual(4); // after 0, 0.4, 1.2 and 2.8 seconds, and the next one after 6
        line.proxy.refuse(false);
        const asked = Date.now();
        await work.delay('it');
        expect(Date.now() - asked).toBeLessThan(2000);
    });

    test.each([
        ['has never been there', false],
        ['has been there', true],
    ])('after stop() nobody tries to reach a broker that %s, until a task is added', async (_what, wasThere) => {
        line.proxy.refuse(!wasThere);
        const { work } = recorder();
        const { extension } = start([work], { broker: line.url });
        if (wasThere) await (await work.delay('first')).get(patience);
        const before = line.proxy.attempts;
        line.proxy.refuse(true);
        await until(() => line.proxy.attempts > before);
        await extension.stop(0);
        await sleep(1200); // one can be under way
        const { attempts } = line.proxy;
        await sleep(2500);
        expect(line.proxy.attempts).toBe(attempts);
        line.proxy.refuse(false);
        await expect(work.delay('next')).resolves.toMatchObject({ id: expect.any(String) });
    });

    test('a process that only adds tries to reach its broker only while somebody waits for it', async () => {
        line.proxy.refuse(true);
        const { work } = recorder();
        open([work], { broker: line.url });
        await expect(impatiently(() => work.delay('refused'))).rejects.toMatchObject({ name: 'BrokerError', maybeAdded: false });
        await sleep(1200); // one can be under way
        const { attempts } = line.proxy;
        expect(attempts).toBeGreaterThan(0);
        await sleep(2500);
        expect(line.proxy.attempts).toBe(attempts);
        line.proxy.refuse(false);
        await expect(work.delay('next')).resolves.toMatchObject({ id: expect.any(String) });
    });

    test('a server that listens again in the meantime works when the broker is back', async () => {
        const { work, ran } = recorder();
        const { extension, log } = start([work], { broker: line.url });
        await (await work.delay('first')).get(patience);
        await sleep(300); // until the worker knows as well that this has been recorded, or stop() waits for it
        await line.proxy.down();
        await expect(extension.stop()).resolves.toBe(true);
        extension.start();
        await until(() => log.at('Error').length > 0);
        await sleep(1000);
        await line.proxy.up();
        await expect((await work.delay('next')).get(patience)).resolves.toBe('did next');
        expect(ran).toEqual(['first', 'next']);
    });

    test.each([
        ['from the start', false],
        ['after it was cut', true],
    ])('a connection that is accepted but never answered %s is replaced', async (_when, wasThere) => {
        Object.assign(TIMING, { callMs: 1000, silenceMs: 1500 });
        const { work } = recorder();
        const { extension, log } = open([work], { broker: line.url });
        if (wasThere) await work.delay('first');
        line.proxy.ignore(true);
        const before = line.proxy.attempts;
        extension.start();
        TIMING.silenceMs = usual.silenceMs; // for the workers, which wait for tasks longer than that
        await until(() => line.proxy.attempts > before);
        await expect(work.delay('ignored')).rejects.toMatchObject({ name: 'BrokerError' });
        line.proxy.ignore(false);
        await until(() => work.delay('next').catch(() => undefined), 5000);
        expect(log.at('Error')).toEqual([expect.stringMatching(/cannot be reached or does not work, trying again: .+/)]);
    });

    test('whoever has the queues of BullMQ can go on using them after the connection was lost', async () => {
        const { work } = recorder();
        const { extension } = open([work], { broker: line.url });
        const [queue] = await extension.queues();
        await expect(queue.getWaitingCount()).resolves.toBe(0);
        await line.proxy.down();
        await sleep(300);
        await line.proxy.up();
        await sleep(1500); // longer than between two attempts to connect
        await expect(queue.getWaitingCount()).resolves.toBe(0);
    });

    test('a broker that no longer answers holds up nobody', async () => {
        const { work, ran } = recorder();
        const { log } = start([work], { broker: line.url });
        await (await work.delay('first')).get(patience);
        line.proxy.hold(true);
        const asked = Date.now();
        await expect(impatiently(() => work.delay('held'))).rejects.toMatchObject({
            maybeAdded: true,
            message: expect.stringMatching(/^\[queue\] it is not known whether work \(.+\) was added: .+ has not answered \(no answer in time\)$/),
        });
        expect(Date.now() - asked).toBeLessThan(3500);
        line.proxy.hold(false);
        await expect((await work.delay('next')).get(patience)).resolves.toBe('did next');
        await sleep(300);
        expect(ran.filter((text) => text !== 'held')).toEqual(['first', 'next']);
        expect(ran.filter((text) => text === 'held').length).toBeLessThanOrEqual(1);
        expect(log.at('Error')).toEqual([expect.stringMatching(/cannot be reached or does not work, trying again: no answer in time/)]);
    });

    test.each<[string, () => unknown, () => unknown]>([
        ['is away', () => line.proxy.down(), () => line.proxy.up()],
        ['no longer answers', () => line.proxy.hold(true), () => line.proxy.hold(false)],
    ])('stop() ends in time while the broker %s, and another process takes over later', async (_what, away, back) => {
        Object.assign(TIMING, { lockMs: 2000, stalledCheckMs: 500 });
        const ran: string[] = [];
        const create = (where: string, wait: boolean) =>
            defineTask<any, any>({
                name: 'work',
                run: async (_data, { signal, attempt }) => {
                    ran.push(`${where} ${attempt}`);
                    if (wait) await new Promise((_, reject) => signal.addEventListener('abort', () => reject(signal.reason)));
                },
            });
        const first = create('first', true);
        const { extension } = start([first], { broker: line.url });
        const result = await first.delay();
        await until(() => ran.length === 1);
        await away();
        const asked = Date.now();
        await expect(extension.stop(500)).resolves.toBe(false);
        expect(Date.now() - asked).toBeLessThan(4000); // the grace and 3 seconds
        await back();
        const second = create('second', false);
        start([second], { broker: line.url });
        await second.asyncResult(result.id).get(patience);
        expect(ran).toEqual(['first 1', 'second 1']);
    });

    test('a second stop() can shorten the time that the first one has given', async () => {
        const finish = gate();
        const { work, ran } = recorder({}, { it: finish.opened });
        const { extension } = start([work], { broker: line.url });
        await work.delay('it');
        await until(() => ran.length === 1);
        await line.proxy.down();
        finish.open(); // it ends, but that cannot be recorded
        const asked = Date.now();
        const first = extension.stop(20_000);
        await sleep(100);
        await expect(extension.stop(0)).resolves.toBe(false);
        await expect(first).resolves.toBe(false);
        const took = Date.now() - asked;
        await line.proxy.up();
        expect(took).toBeLessThan(5000);
    });

    describe('an address that never works', () => {
        let extension: QueueExtension;
        afterEach(() => extension.stop(0));

        const startAt = (change: (address: URL) => void) => {
            const address = new URL(line.url);
            change(address);
            const { work } = recorder();
            extension = queue({ tasks: [work], broker: address.href });
            const log = init(extension);
            extension.start();
            return { log, work };
        };

        test('gives a reason, also if there are two hosts behind it', async () => {
            await line.proxy.down();
            const { log } = startAt((address) => (address.hostname = 'localhost')); // 127.0.0.1 and ::1
            await until(() => log.at('Error').length > 0);
            expect(log.at('Error')).toEqual([expect.stringMatching(/trying again: .*ECONNREFUSED/)]);
        });

        test('shows a wrong password at the start, but never writes it', async () => {
            const { log, work } = startAt((address) => Object.assign(address, { username: address.username || 'nobody', password: 'hunter2' }));
            await until(() => log.at('Error').length > 0);
            const reason = /(WRONGPASS|password authentication failed)/;
            expect(log.at('Error')).toEqual([expect.stringMatching(`cannot be reached or does not work, trying again: .*${reason.source}`)]);
            const error = await impatiently(() => work.delay()).catch((thrown: Error) => thrown);
            expect(error).toMatchObject({ name: 'BrokerError', maybeAdded: false, message: expect.stringMatching(reason) });
            expect(printed(log) + inspect(error, { depth: 9, showHidden: true })).not.toContain('hunter2');
        });
    });
}
