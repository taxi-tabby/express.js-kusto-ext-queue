import { chain, chord, defineTask, group, queue } from '../src';

/** What is refused before anything is sent to a broker. */
const task = (name = 'work'): any => defineTask<any, any>({ name, run: () => null });

function used(...tasks: any[]) {
    queue({ tasks, broker: 'memory' });
    return tasks;
}

const said = (create: () => unknown): string => {
    try {
        create();
    } catch (error) {
        return (error as Error).message;
    }
    throw new Error('it was accepted');
};

test.each<[string, () => unknown, RegExp]>([
    ['a group in the middle of a chain', () => chain(task().s(), group([task().s()])), /^\[queue\] chain: only its first step can be a group or a chord.*inside a task/],
    ['a chord in the middle of a chain', () => chain(task().s(), chord([task().s()], task().s()), task().s()), /^\[queue\] chain: only its first step can be/],
    ['a chain that begins with a group in the middle of a chain', () => chain(task().s(), chain(group([]), task().s())), /only its first step can be/],
    ['a group at the end of a chord', () => chord([task().s()], group([task().s()])), /^\[queue\] chord: its last step cannot be a group or a chord/],
    ['a chain of nothing', () => (chain as any)(), /^\[queue\] chain: needs at least one step/],
    ['a task instead of a step', () => chain(task().s(), task()), /^\[queue\] chain: step 2 must be made by \.s\(\), chain\(\), group\(\) or chord\(\), got the task "work" itself \(write \.s\(data\)\)/],
    ['something else', () => group([task().s(), undefined as any]), /^\[queue\] group: step 2 must be made by .*, got undefined/],
    ['steps that are not in a list', () => (group as any)(task().s(), task().s()), /^\[queue\] group: needs a list of steps, got /],
    ['a chord without a list', () => (chord as any)(task().s(), task().s()), /^\[queue\] chord: needs a list of steps, got /],
    ['a chord without a last step', () => (chord as any)([task().s()]), /^\[queue\] chord: the last step must be made by .*, got undefined/],
    ['an endless chain', () => chain(...Array.from({ length: 501 }, () => task().s())), /^\[queue\] at most 500 steps can follow one another, got 501/],
    ['too many steps', () => chord(Array.from({ length: 101 }, () => group(Array(100).fill(task().s()))), task().s()), /^\[queue\] at most 10000 steps can be added at once, got more: let a task add the next ones/],
    ['data that JSON would change', () => task().s({ when: new Date() }), /^\[queue\] work: data\.when is a Date/],
])('refuses %s', (_what, create, message) => {
    expect(said(create)).toMatch(message);
});

test('refuses tasks that are not in use, or not together', async () => {
    const [here] = used(task('here'));
    await expect(chain(here.s(), task('lost').s()).delay()).rejects.toThrow(/^\[queue\] the task "lost" is not in use: list it in queue/);
    const [there] = used(task('there'));
    await expect(chain(here.s(), there.s()).delay()).rejects.toThrow(/^\[queue\] the tasks "here" and "there" are not in the same queue\(\)/);
});

test('takes the data as it is at that moment, and can be used again', async () => {
    const received: unknown[] = [];
    const note = defineTask<any, any>({ name: 'note', run: (data) => void received.push(data) });
    const extension = queue({ tasks: [note], broker: 'memory' });
    const data = { list: [1] };
    const step = note.s(data);
    data.list.push(2);
    const steps = chain(step, step);
    const results = [await steps.delay(), await steps.delay(), await step.delay()];
    expect(new Set(results.map(({ id }) => id)).size).toBe(3);
    extension.start();
    for (const result of results) await result.get({ timeout: '5s' });
    await extension.stop();
    expect(received).toEqual(Array.from({ length: 5 }, () => ({ list: [1] })));
});
