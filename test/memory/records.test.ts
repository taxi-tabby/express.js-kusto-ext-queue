import { defineTask } from '../../src';
import { records } from '../contract/records';
import { on, sleep, until, workbench } from '../support/brokers';

on('memory', records);

on('memory', (broker) => {
    const { start } = workbench(broker);
    afterEach(() => jest.restoreAllMocks());

    test('a rate limit for a month waits without asking all the time', async () => {
        let ran = 0;
        const work = defineTask({ name: 'work', run: () => void ran++ });
        const timers = jest.spyOn(global, 'setTimeout');
        start([work], { queues: { default: { rateLimit: { max: 1, per: '30d' } } } });
        for (let i = 0; i < 2; i++) await work.delay();
        await until(() => ran === 1);
        await sleep(100);
        expect(ran).toBe(1);
        const longest = Math.max(...timers.mock.calls.map(([, ms]) => ms ?? 0));
        expect(longest).toBeGreaterThan(1000);
        expect(longest).toBeLessThan(2 ** 31); // Node.js makes 1 ms of anything longer
    });
});
