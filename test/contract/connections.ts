import { breakable, recorder } from '../support/breakable';
import { sleep, until } from '../support/brokers';
import type { TestBroker } from '../support/brokers';

const patience = { timeout: '15s' } as const;

/** What stays open would keep the process running. */
export function connections(broker: TestBroker): void {
    const { start, line } = breakable(broker);
    const queues = { default: {}, heavy: {} };
    const adding = broker.name === 'redis' ? 1 : 0; // the pool of PostgreSQL closes what it does not need

    test('stop() closes the connections of the workers', async () => {
        const { work } = recorder();
        const { extension } = start([work], { broker: line.url, queues });
        for (let n = 0; n < 6; n++) {
            await expect((await work.delay(`${n}`)).get(patience)).resolves.toBe(`did ${n}`);
            expect(line.proxy.connections).toBeGreaterThan(adding);
            await extension.stop();
            await until(() => line.proxy.connections === adding);
            await sleep(200);
            expect(line.proxy.connections).toBe(adding);
            extension.start();
        }
    });

    test('also after a task that was still running', async () => {
        const { ran, work } = recorder({}, { slow: sleep(500) });
        const { extension } = start([work], { broker: line.url, queues });
        await work.delay('slow');
        await until(() => ran.length === 1);
        await extension.stop();
        await until(() => line.proxy.connections === adding);
        await sleep(1000);
        expect(line.proxy.connections).toBe(adding);
    });

    test.each([
        ['is away', () => line.proxy.down(), () => line.proxy.up()],
        ['no longer answers', () => line.proxy.hold(true), () => line.proxy.hold(false)],
    ])('also while the broker %s', async (_what, away, back) => {
        const { work } = recorder();
        const { extension } = start([work], { broker: line.url, queues });
        await (await work.delay('first')).get(patience);
        await away();
        await sleep(300);
        await extension.stop();
        await back();
        await until(() => work.delay('next').catch(() => false));
        await sleep(2500); // longer than between two attempts to connect
        expect(line.proxy.connections).toBe(adding);
    });
}
