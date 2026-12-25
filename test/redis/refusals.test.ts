import { Redis } from 'ioredis';
import { BrokerError, chord, group } from '../../src';
import { impatiently, recorder } from '../support/breakable';
import { gate, sleep, until, workbench } from '../support/brokers';

const patience = { timeout: '15s' } as const;

/** A server of its own, because the other tests would notice. It must have been started so that it cannot write to its disk. */
const url = process.env.REDIS_SPARE_URL ?? '';

(url ? describe : describe.skip)('a Redis', () => {
    const { start } = workbench({ name: 'redis', url });
    let admin: Redis;
    beforeAll(() => void (admin = new Redis(url)));
    afterAll(() => admin.quit());
    const tell = (command: string) => {
        const [name, ...args] = command.split(' ');
        return admin.call(name, ...args);
    };

    describe.each<[string, RegExp, string, string]>([
        ['has become a replica', /READONLY/, 'REPLICAOF 127.0.0.1 1', 'REPLICAOF NO ONE'],
        ['has lost its replicas', /NOREPLICAS/, 'CONFIG SET min-replicas-to-write 1', 'CONFIG SET min-replicas-to-write 0'],
        ['cannot save to its disk', /MISCONF/, 'CONFIG SET stop-writes-on-bgsave-error yes', 'CONFIG SET stop-writes-on-bgsave-error no'],
    ])('that %s', (_what, reason, breakIt, mendIt) => {
        beforeAll(async () => {
            await admin.bgsave();
            await until(async () => /rdb_last_bgsave_status:err/.test(await admin.info('persistence')));
        });
        afterEach(() => tell(mendIt));

        test('loses nothing and runs nothing twice', async () => {
            const finish = gate();
            const { work, ran } = recorder({ retries: 3, retryDelay: '1s' }, { long: finish.opened });
            const { log } = start([work]);
            const long = await work.delay('long');
            await until(() => ran.length === 1);
            await tell(breakIt);
            const waiting = work.delay('waiting');
            finish.open();
            await sleep(1500);
            await tell(mendIt);
            await expect((await waiting).get(patience)).resolves.toBe('did waiting');
            await expect(long.get(patience)).resolves.toBe('did long');
            await expect(long.status()).resolves.toMatchObject({ state: 'success', attempts: 1, error: null });
            expect(ran).toEqual(['long', 'waiting']);
            expect(log.at('Error')).toEqual([expect.stringMatching(reason)]);
            expect(log.at('Info').filter((message) => /works again/.test(message))).toHaveLength(1);
        });

        test('holds up nobody for longer than a broker that is away', async () => {
            const { work, ran } = recorder();
            start([work]);
            await (await work.delay('first')).get(patience);
            await tell(breakIt);
            await expect(impatiently(() => work.delay('refused'))).rejects.toMatchObject({ maybeAdded: false, message: expect.stringMatching(reason) });
            await tell(mendIt);
            await expect((await work.delay('next')).get(patience)).resolves.toBe('did next');
            expect(ran).toEqual(['first', 'next']);
        });
    });

    describe('that is full', () => {
        afterEach(() => tell('CONFIG SET maxmemory 0'));

        test('refuses at once, but records what ends, and goes on when there is room again', async () => {
            const finish = gate();
            const { work, ran } = recorder({}, { long: finish.opened });
            const { log } = start([work]);
            const long = await work.delay('long');
            await until(() => ran.length === 1);
            await tell('CONFIG SET maxmemory 1');
            const asked = Date.now();
            const error: BrokerError = await work.delay('refused').then(() => { throw new Error('it was added') }, (thrown) => thrown); // prettier-ignore
            expect(Date.now() - asked).toBeLessThan(1000);
            expect(error).toMatchObject({ name: 'BrokerError', maybeAdded: false, message: expect.stringMatching(/ was not added: .+ has refused \(.*OOM command not allowed/) });
            finish.open();
            await expect(long.get(patience)).resolves.toBe('did long');
            await tell('CONFIG SET maxmemory 0');
            await expect((await work.delay('next')).get(patience)).resolves.toBe('did next');
            expect(ran).toEqual(['long', 'next']);
            expect(log.at('Error')).toEqual([]);
        });

        test('takes a group as a whole or not at all', async () => {
            const { work, ran } = recorder({}, {});
            start([work], { queues: { default: { concurrency: 50 } } });
            await (await work.delay('first')).get(patience);
            const outcomes: string[] = [];
            for (const roomKb of [20, 100, 200, 300, 400, 600, 1000, 4000]) {
                ran.length = 0;
                const used = Number(/used_memory:(\d+)/.exec(await admin.info('memory'))![1]);
                await tell(`CONFIG SET maxmemory ${used + roomKb * 1024}`);
                const texts = Array.from({ length: 200 }, (_, n) => `${n} ${'x'.repeat(1000)}`);
                const outcome = await group(texts.map((text) => work.s(text)))
                    .delay()
                    .catch((error: BrokerError) => error);
                await tell('CONFIG SET maxmemory 0');
                if (outcome instanceof Error) await sleep(300);
                else await outcome.get(patience);
                expect(ran.length).toBe(outcome instanceof Error ? 0 : 200);
                outcomes.push(outcome instanceof Error ? outcome.message : 'added');
            }
            expect(outcomes).toContain('added');
            const refused = outcomes.filter((outcome) => outcome !== 'added');
            expect(refused.length).toBeGreaterThan(0);
            for (const message of refused) expect(message).toMatch(/ was not added: .+ has refused \(.*OOM command not allowed/);
        });
    });

    test('that may drop tasks is reported', async () => {
        await tell('CONFIG SET maxmemory-policy allkeys-lru');
        const { extension, log } = start([recorder().work]);
        await extension.queues();
        await tell('CONFIG SET maxmemory-policy noeviction');
        expect(log.at('Warn')).toEqual([expect.stringMatching(/ can drop tasks without a trace: its maxmemory-policy is 'allkeys-lru', but has to be 'noeviction'$/)]);
    });

    test('that has forgotten the scripts gets them again', async () => {
        const { work, ran } = recorder();
        start([work]);
        await (await work.delay('first')).get(patience);
        await tell('SCRIPT FLUSH');
        // Its connection has sent the script for a single task before, but not yet the one for a group.
        const all = await group(['a', 'b', 'c'].map((text) => work.s(text))).delay();
        await expect(all.get(patience)).resolves.toEqual(['did a', 'did b', 'did c']);
        await tell('SCRIPT FLUSH');
        await expect((await work.delay('next')).get(patience)).resolves.toBe('did next');
        await tell('SCRIPT FLUSH');
        const last = await chord([work.s('d'), work.s('e')], work.s('last')).delay();
        await expect(last.get(patience)).resolves.toBe('did last');
        expect(ran.sort()).toEqual(['a', 'b', 'c', 'd', 'e', 'first', 'last', 'next']);
    });
});
