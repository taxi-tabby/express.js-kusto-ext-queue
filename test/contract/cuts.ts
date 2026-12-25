import { defineTask, group } from '../../src';
import type { TaskContext } from '../../src';
import { TIMING } from '../../src/timing';
import { breakable, recorder } from '../support/breakable';
import { sleep, until } from '../support/brokers';
import type { TestBroker } from '../support/brokers';
import type { Moment } from '../support/tcpProxy';

const patience = { timeout: '15s' } as const;

/** What happens when the connection breaks at the worst moment. */
export function cuts(broker: TestBroker): void {
    const { open, start, line } = breakable(broker);
    /** Only in what removes a task. */
    const removal = broker.name === 'redis' ? ':repeat' : 'remove(';

    describe.each<Moment>(['before', 'after'])('a connection that breaks %s the broker has been told', (moment) => {
        test('neither loses nor doubles a task that is being added', async () => {
            const { work, ran } = recorder();
            start([work], { broker: line.url });
            await (await work.delay('first')).get(patience);
            const cut = line.proxy.cut('second', moment);
            const result = await work.delay('second');
            await cut;
            await expect(result.get(patience)).resolves.toBe('did second');
            await sleep(300);
            expect(ran).toEqual(['first', 'second']);
        });

        test('neither loses nor doubles the members of a group that is being added', async () => {
            const { work, ran } = recorder();
            start([work], { broker: line.url });
            await (await work.delay('first')).get(patience);
            const cut = line.proxy.cut('member 1', moment);
            const result = await group([0, 1, 2].map((n) => work.s(`member ${n}`))).delay();
            await cut;
            await expect(result.get(patience)).resolves.toEqual(['did member 0', 'did member 1', 'did member 2']);
            await sleep(300);
            expect(ran.sort()).toEqual(['first', 'member 0', 'member 1', 'member 2']);
        });

        test('neither loses the end of a task nor runs it again', async () => {
            const { work, ran } = recorder({ retries: 3, retryDelay: '1s' });
            const { extension, log } = start([work], { broker: line.url });
            const cut = line.proxy.cut('did it', moment);
            const result = await work.delay('it');
            await cut;
            await expect(result.get(patience)).resolves.toBe('did it');
            await expect((await work.delay('next')).get(patience)).resolves.toBe('did next');
            await sleep(1500);
            expect(ran).toEqual(['it', 'next']);
            await expect(result.status()).resolves.toMatchObject({ state: 'success', attempts: 1, error: null });
            await expect(extension.stop()).resolves.toBe(true);
            expect(log.at('Error').filter((message) => !/cannot be reached/.test(message))).toEqual([]);
        });
    });

    test('a task that runs while somebody revokes it is not removed', async () => {
        const { work } = recorder();
        open([work], { broker: line.url });
        const result = await work.delay('it');
        const stalled = line.proxy.stall(removal);
        const revoked = result.revoke();
        const goOn = await stalled;
        const other = recorder();
        start([other.work]);
        await other.work.asyncResult(result.id).get(patience);
        goOn();
        await expect(revoked).resolves.toBe(false);
        await expect(result.status()).resolves.toMatchObject({ state: 'success', result: 'did it' });
    });

    test('a failed task that somebody starts again while another one forgets it is not removed', async () => {
        const failing = () => defineTask({ name: 'work', run: () => Promise.reject(new Error('no')) });
        const work = failing();
        const { extension } = open([work], { broker: line.url });
        const result = await work.delay();
        const { extension: worker } = start([failing()]);
        await until(async () => (await result.status())?.state === 'failure');
        await worker.stop();
        const [queue] = await worker.queues();
        const stalled = line.proxy.stall(removal);
        const forgotten = result.forget();
        const goOn = await stalled;
        await (await queue.getJob(`work/${result.id}`))!.retry();
        goOn();
        await expect(forgotten).resolves.toBe(false);
        expect((await extension.status()).default.waiting).toBe(1);
    });

    // The computer itself would find that out only after a quarter of an hour.
    test('a connection that falls silent is replaced, and what has ended is recorded', async () => {
        TIMING.silenceMs = 2000;
        const ran: number[] = [];
        const run = (_data: unknown, { attempt }: TaskContext) => {
            ran.push(attempt);
            line.proxy.forget();
            return 'done';
        };
        const work = defineTask<any, any>({ name: 'work', run });
        start([work], { broker: line.url });
        const result = await work.delay();
        await expect(result.get({ timeout: '12s' })).resolves.toBe('done');
        await expect(result.status()).resolves.toMatchObject({ state: 'success', attempts: 1 });
        expect(ran).toEqual([1]);
    });
}
