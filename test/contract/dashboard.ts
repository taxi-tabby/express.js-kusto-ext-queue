import { chain, defineTask, group } from '../../src';
import { recorder } from '../support/breakable';
import { sleep, until, workbench } from '../support/brokers';
import type { TestBroker } from '../support/brokers';

const patience = { timeout: '15s' } as const;

/** What others can do with the queues of BullMQ, for example in a dashboard. */
export function dashboard(broker: TestBroker): void {
    const { open, start } = workbench(broker);

    test('a step that somebody removes is missed, instead of being left out of the results', async () => {
        const { work, ran } = recorder();
        const { extension } = open([work]);
        const all = await group(['a', 'b', 'c'].map((text) => work.s(text))).delay();
        const last = await chain(work.s('first'), work.s('last')).delay();
        const [queue] = await extension.queues();
        await (await queue.getJob(`work/${all.id}.1`))!.remove();
        await (await queue.getJob(`work/${last.id}.p1`))!.remove();
        extension.start();
        await expect(all.get(patience)).rejects.toThrow(/ failed: 1 of 3 results of the steps before it are missing$/);
        await expect(last.get(patience)).rejects.toThrow(/ failed: 1 of 1 results of the steps before it are missing$/);
        expect(ran.sort()).toEqual(['a', 'c']);
    });

    test('a task that has failed can be tried again', async () => {
        let works = false;
        const { work, ran } = recorder({ run: (text: string) => { ran.push(text); if (!works) throw new Error('not yet'); return `did ${text}`; } }); // prettier-ignore
        const { extension } = start([work]);
        const result = await work.delay('it');
        await expect(result.get(patience)).rejects.toThrow('not yet');
        works = true;
        const [queue] = await extension.queues();
        await (await queue.getJob(`work/${result.id}`))!.retry();
        await expect(result.get(patience)).resolves.toBe('did it');
        await expect(result.status()).resolves.toMatchObject({ state: 'success', error: null });
        expect(ran).toEqual(['it', 'it']);
    });

    test('a step that somebody tries again comes too late for the next one, which fails and says why', async () => {
        let works = false;
        const create = () => [
            defineTask({ name: 'first', run: () => { if (!works) throw new Error('not yet'); } }), // prettier-ignore
            defineTask({ name: 'last', queue: 'heavy', run: () => 'ran' }),
        ];
        const [first, last] = create();
        const { extension } = start([first, last], { queues: { heavy: {} }, worker: 'default' });
        const result = await chain(first.s(), last.s()).delay();
        const [queue] = await extension.queues();
        const id = `first/${result.id}.p1`;
        await until(async () => (await queue.getJobState(id)) === 'failed');
        works = true;
        await (await queue.getJob(id))!.retry();
        await until(async () => (await queue.getJobState(id)) === 'completed');
        const { log } = start(create(), { queues: { heavy: {} }, worker: 'heavy' });
        await expect(result.get(patience)).rejects.toThrow(/ failed: first$/);
        expect(log.at('Warn')).toEqual([expect.stringMatching(/^\[queue\] last \(.+\): not run, because a step before it failed: first$/)]);
    });

    test('a task that waits for its time can be started at once', async () => {
        const { work } = recorder();
        const { extension } = start([work]);
        const result = await work.applyAsync('it', { countdown: '1h' });
        const [queue] = await extension.queues();
        await (await queue.getJob(`work/${result.id}`))!.promote();
        await expect(result.get(patience)).resolves.toBe('did it');
    });

    test('a queue can be paused, and what is in it counts as waiting', async () => {
        const { work, ran } = recorder();
        const { extension } = start([work]);
        await (await work.delay('first')).get(patience);
        const [queue] = await extension.queues();
        await queue.pause();
        const result = await work.delay('second');
        await sleep(500);
        expect(ran).toEqual(['first']);
        expect((await extension.status()).default).toMatchObject({ waiting: 1, active: 0 });
        await queue.resume();
        await expect(result.get(patience)).resolves.toBe('did second');
    });

    test('a task that somebody removes is gone', async () => {
        const { work } = recorder();
        const { extension } = open([work]);
        const result = await work.delay('it');
        const [queue] = await extension.queues();
        await (await queue.getJob(`work/${result.id}`))!.remove();
        await until(async () => (await result.status()) === null);
    });
}
