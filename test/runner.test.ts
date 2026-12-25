import { defineTask, NoRetry, Retry } from '../src';
import type { TaskContext, TaskOptions } from '../src';
import { resolveOptions } from '../src/definition';
import { Log } from '../src/log';
import { Runner } from '../src/runner';
import type { ActiveJob, StepResults } from '../src/runner';
import { TIMING } from '../src/timing';
import { printed, recordingLog } from './support/log';

beforeEach(() => void jest.useFakeTimers());
afterEach(() => {
    jest.useRealTimers();
    jest.restoreAllMocks();
});

const MINUTE = 60_000;
const HOUR = 60 * MINUTE;

/** A runner with one task, `mail.send`, and what it does with a job. */
function setup(options: Partial<TaskOptions<any, any>> = {}) {
    const lines = recordingLog();
    const log = new Log();
    log.target = lines;
    const { tasks } = resolveOptions({ tasks: [defineTask<any, any>({ name: 'mail.send', run: () => 'ok', ...options })] });
    const runner = new Runner(tasks, log);
    const run = (job: Partial<ActiveJob> = {}) => runner.run(jobOf(job));
    return { runner, lines, run };
}

function jobOf(job: Partial<ActiveJob> = {}): ActiveJob {
    return {
        id: 'id-1',
        name: 'mail.send',
        data: { to: 'secret@example.com' },
        attempt: 1,
        unknown: async () => ({ forMs: 0, times: 0 }),
        interrupted: async () => false,
        results: async (): Promise<StepResults> => ({ values: {}, failures: {} }),
        saveProgress: async () => undefined,
        ...job,
    };
}

const failure = (message: unknown) => ({ kind: 'failure', error: expect.objectContaining({ message }) });
const retry = (delayMs: unknown, message: unknown = expect.any(String)) => ({
    kind: 'retry',
    delayMs,
    error: expect.objectContaining({ message }),
});

/** A task that waits until its signal is aborted, and then does what it is told. */
const untilAborted =
    (then: (reason: Error) => unknown) =>
    (_data: unknown, { signal }: TaskContext) =>
        new Promise((resolve, reject) => {
            signal.addEventListener('abort', () => {
                try {
                    resolve(then(signal.reason));
                } catch (error) {
                    reject(error);
                }
            });
        });
const ignoreTheSignal = () => new Promise(() => undefined);

describe('one attempt', () => {
    test('hands over the data and the context, and returns the result', async () => {
        const run = jest.fn(async (_data: unknown, _context: TaskContext) => ({ sent: true }));
        const { lines, run: attempt } = setup({ run });
        await expect(attempt({ attempt: 3 })).resolves.toEqual({ kind: 'success', result: { sent: true } });
        const [data, context] = run.mock.calls[0];
        expect(data).toEqual({ to: 'secret@example.com' });
        expect(context).toMatchObject({ id: 'id-1', attempt: 3, previous: undefined });
        expect(context.signal.aborted).toBe(false);
        const about = (what: string) => expect.stringMatching(new RegExp(`^\\[queue\\] mail\\.send \\(id-1\\): ${what}$`));
        // Not at Info, because there can be thousands in a minute.
        expect(lines.at('Debug')).toEqual([about('started, attempt 3'), about('done in \\d+ms')]);
        expect(lines.lines).toHaveLength(2);
    });

    test('a task without data gets undefined, and one without a result is stored as null', async () => {
        const run = jest.fn();
        await expect(setup({ run }).run({ data: null })).resolves.toEqual({ kind: 'success', result: null });
        expect(run.mock.calls[0][0]).toBeUndefined();
    });

    test('runs as a method, so that it can use `this`', async () => {
        const options = { name: 'mail.send', from: 'me', run() { return (this as any).from; } };
        await expect(setup(options as any).run()).resolves.toEqual({ kind: 'success', result: 'me' });
    });

    test.each<[string, unknown, string | RegExp]>([
        ['an error', new TypeError('no such host'), 'no such host'],
        ['text', 'no such host', 'no such host'],
        ['nothing', undefined, 'undefined'],
        ['an object', { message: 'no such host', code: 5 }, 'no such host'],
    ])('fails if it throws %s', async (_what, thrown, message) => {
        const { lines, run } = setup({ run: () => { throw thrown; } }); // prettier-ignore
        await expect(run()).resolves.toEqual(failure(message));
        expect(lines.at('Error')).toEqual([expect.stringMatching(/^\[queue\] mail\.send \(id-1\): failed after \d+ms$/)]);
    });

    test('logs what is behind an error, and never the data', async () => {
        const error = new Error('fetch failed', { cause: new Error('ECONNREFUSED') });
        const { lines, run } = setup({ run: async () => Promise.reject(error) });
        await run();
        expect(lines.lines.find(({ level }) => level === 'Error')!.meta).toEqual({ error, causes: [error.cause] });
        expect(printed(lines)).not.toContain('secret');
    });
});

describe('retries', () => {
    const failing = (options: object = {}) => setup({ retries: 2, run: () => Promise.reject(new Error('busy')), ...options });

    test('waits longer each time, by half to all of the delay, and gives up after the last one', async () => {
        const { lines, run } = failing();
        jest.spyOn(Math, 'random').mockReturnValue(0);
        await expect(run({ attempt: 1 })).resolves.toEqual(retry(2500, 'busy'));
        await expect(run({ attempt: 2 })).resolves.toEqual(retry(5000, 'busy'));
        jest.spyOn(Math, 'random').mockReturnValue(0.9999999);
        await expect(run({ attempt: 1 })).resolves.toEqual(retry(5000, 'busy'));
        await expect(run({ attempt: 2 })).resolves.toEqual(retry(10_000, 'busy'));
        await expect(run({ attempt: 3 })).resolves.toEqual(failure('busy'));
        expect(lines.at('Warn')[0]).toMatch(/^\[queue\] mail\.send \(id-1\): attempt 1 of 3 failed after \d+ms, the next in 2500ms$/);
        expect(lines.at('Error')).toEqual([expect.stringMatching(/mail\.send \(id-1\): attempt 3 of 3 failed after \d+ms, giving up$/)]);
    });

    test('doubles up to an hour, but takes a longer delay as it is', async () => {
        jest.spyOn(Math, 'random').mockReturnValue(1 - 1e-12);
        await expect(failing({ retries: 99 }).run({ attempt: 90 })).resolves.toEqual(retry(HOUR));
        await expect(failing({ retries: 99, retryDelay: '6h' }).run({ attempt: 90 })).resolves.toEqual(retry(6 * HOUR));
    });

    test('Retry chooses the delay', async () => {
        const after = (countdown: any) => failing({ run: () => Promise.reject(new Retry({ countdown })) }).run();
        await expect(after('10m')).resolves.toEqual(retry(10 * MINUTE, 'the task asked to be run again'));
        await expect(after(0)).resolves.toEqual(retry(0));
    });

    test('Retry without a countdown waits as usual, and carries its cause', async () => {
        jest.spyOn(Math, 'random').mockReturnValue(0);
        const cause = new Error('429 Too Many Requests');
        await expect(failing({ run: () => Promise.reject(new Retry({ cause })) }).run()).resolves.toEqual(retry(2500, cause.message));
    });

    test.each([
        [NaN, /countdown must be/],
        [Date.UTC(2026, 0), /countdown can be at most 10 years/], // when to try again, instead of how long to wait
    ])('a Retry with a countdown that makes no sense is an ordinary failure: %p', async (countdown, message) => {
        const run = () => { throw new Retry({ countdown }); }; // prettier-ignore
        const verdict: any = await failing({ run }).run();
        expect(verdict).toEqual(retry(expect.any(Number), expect.stringMatching(message)));
        expect(verdict.delayMs).toBeLessThanOrEqual(5000);
    });

    test('Retry cannot do more than `retries`, and the error says so', async () => {
        const run = () => Promise.reject(new Retry({ message: 'not ready' }));
        await expect(failing({ run }).run({ attempt: 3 })).resolves.toEqual(failure('not ready (it asked for another try, but its 2 retries are used up)'));
        await expect(setup({ run }).run()).resolves.toEqual(failure('not ready (it asked for another try, but it has no `retries`)'));
    });

    test('NoRetry fails at once', async () => {
        const { lines, run } = failing({ run: () => Promise.reject(new NoRetry('no such address')) });
        await expect(run()).resolves.toEqual(failure('no such address'));
        expect(lines.at('Error')).toEqual([expect.stringMatching(/attempt 1 of 3 failed after \d+ms, giving up$/)]);
    });

    test('a result that cannot be stored fails at once: the work is done, doing it again would not help', async () => {
        const { run } = failing({ run: () => ({ when: new Date() }) });
        await expect(run()).resolves.toEqual(failure(expect.stringMatching(/^the work is done, but result\.when is a Date/)));
    });
});

describe('timeout', () => {
    test('aborts the signal and counts as a failure, whatever the function does then', async () => {
        const reasons: Error[] = [];
        for (const react of [(reason: Error) => { throw reason; }, () => 'half done']) { // prettier-ignore
            const { run } = setup({ timeout: '30s', run: untilAborted((reason) => (reasons.push(reason), react(reason))) });
            const verdict = run();
            await jest.advanceTimersByTimeAsync(29_999);
            expect(reasons).toHaveLength(0);
            await jest.advanceTimersByTimeAsync(1);
            await expect(verdict).resolves.toEqual(failure('timed out after 30000ms'));
            expect(reasons.pop()!.name).toBe('TimeoutError');
        }
    });

    test('is tried again if there are retries', async () => {
        const verdict = setup({ timeout: 1000, retries: 1, run: untilAborted((reason) => Promise.reject(reason)) }).run();
        await jest.advanceTimersByTimeAsync(1000);
        await expect(verdict).resolves.toEqual(retry(expect.any(Number), 'timed out after 1000ms'));
    });

    test('keeps what the function threw afterwards, if it is more than the abort', async () => {
        const reason = new Error('rollback failed');
        const verdict = setup({ timeout: 1000, run: untilAborted(() => Promise.reject(reason)) }).run();
        await jest.advanceTimersByTimeAsync(1000);
        expect(((await verdict) as { error: Error }).error.cause).toBe(reason);
    });

    test('gives a function that ignores the signal 5 more seconds, and says when it ends after all', async () => {
        let end!: () => void;
        const { lines, run } = setup({ timeout: '30s', run: () => new Promise<void>((resolve) => (end = resolve)) });
        const settled = jest.fn();
        void run().then(settled);
        await jest.advanceTimersByTimeAsync(34_999);
        expect(settled).not.toHaveBeenCalled();
        await jest.advanceTimersByTimeAsync(1);
        expect(settled).toHaveBeenCalledWith(failure('timed out after 30000ms'));
        expect(lines.at('Warn')).toEqual([expect.stringMatching(/mail\.send \(id-1\): still running, it does not react to `signal`/)]);
        await jest.advanceTimersByTimeAsync(5000);
        end();
        await jest.advanceTimersByTimeAsync(0);
        expect(lines.at('Warn')[1]).toMatch(/mail\.send \(id-1\): ended at last, 40000ms after it started/);
    });

    test('leaves nothing behind when the function ends in time', async () => {
        await setup({ timeout: '30s' }).run();
        expect(jest.getTimerCount()).toBe(0);
    });
});

test('warns about a task without a timeout after 15 minutes, 30, 60, …', async () => {
    const { lines, runner, run } = setup({ run: ignoreTheSignal });
    void run();
    await jest.advanceTimersByTimeAsync(61 * MINUTE);
    expect(lines.at('Warn')).toEqual([15, 30, 60].map((minutes) => expect.stringContaining(`mail.send (id-1): has been running for ${minutes} minutes`)));
    expect(runner.running).toEqual(['mail.send (id-1)']);
    runner.giveUp();
});

describe('once', () => {
    test('does not run again what may have run before', async () => {
        const run = jest.fn();
        const { lines, run: attempt } = setup({ once: true, run });
        await expect(attempt({ interrupted: async () => true })).resolves.toEqual(failure(expect.stringMatching(/unknown whether .* ended/)));
        expect(run).not.toHaveBeenCalled();
        expect(lines.at('Error')).toHaveLength(1);
        await expect(attempt()).resolves.toEqual({ kind: 'success', result: null });
    });

    test('goes back if the server stops before that is known', async () => {
        const run = jest.fn();
        const { runner, run: attempt } = setup({ once: true, run });
        const verdict = attempt({ interrupted: () => new Promise((resolve) => setTimeout(() => resolve(false), 100)) });
        runner.takeNoMore();
        await jest.advanceTimersByTimeAsync(100);
        await expect(verdict).resolves.toEqual({ kind: 'back' });
        expect(run).not.toHaveBeenCalled();
    });

    test('other tasks run again, without asking', async () => {
        const interrupted = jest.fn(async () => true);
        await expect(setup().run({ interrupted })).resolves.toEqual({ kind: 'success', result: 'ok' });
        expect(interrupted).not.toHaveBeenCalled();
    });

    test('cannot ask for a retry', async () => {
        const run = () => Promise.reject(new Retry({ message: 'not ready' }));
        await expect(setup({ once: true, run }).run()).resolves.toEqual(failure('not ready (it asked for another try, but it is a `once` task)'));
    });
});

describe('when the server stops', () => {
    test('what arrives late goes back untouched', async () => {
        const run = jest.fn();
        const { runner, run: attempt } = setup({ run });
        runner.takeNoMore();
        await expect(attempt()).resolves.toEqual({ kind: 'back' });
        expect(run).not.toHaveBeenCalled();
    });

    test('what is running can end', async () => {
        let end!: (value: unknown) => void;
        const { runner, run } = setup({ run: () => new Promise((resolve) => (end = resolve)) });
        const verdict = run();
        await jest.advanceTimersByTimeAsync(0);
        runner.takeNoMore();
        end('ok');
        await expect(verdict).resolves.toEqual({ kind: 'success', result: 'ok' });
    });

    test.each<[string, (reason: Error) => unknown]>([
        ['throws', (reason) => Promise.reject(reason)],
        ['returns, which may mean that it broke off', () => 'half done'],
    ])('what is aborted and %s goes back', async (_what, react) => {
        const { lines, runner, run } = setup({ run: untilAborted(react) });
        const verdict = run();
        await jest.advanceTimersByTimeAsync(0);
        runner.abort('the server is stopping');
        await expect(verdict).resolves.toEqual({ kind: 'back' });
        expect(lines.at('Warn')).toEqual([expect.stringMatching(/mail\.send \(id-1\): aborted .*goes back to the queue/)]);
    });

    test('what ignores that goes back when time is up', async () => {
        const { runner, run } = setup({ run: ignoreTheSignal });
        const verdict = run();
        await jest.advanceTimersByTimeAsync(0);
        runner.abort('the server is stopping');
        expect(runner.running).toEqual(['mail.send (id-1)']);
        runner.giveUp();
        await expect(verdict).resolves.toEqual({ kind: 'back' });
        expect(runner.running).toEqual([]);
    });

    test('a `once` task is not handed back: it has succeeded if it returns, otherwise nobody knows', async () => {
        const stopped = async (run: any) => {
            const { runner, run: attempt } = setup({ once: true, run });
            const verdict = attempt();
            await jest.advanceTimersByTimeAsync(0);
            runner.abort('the server is stopping');
            await jest.advanceTimersByTimeAsync(0);
            runner.giveUp();
            return verdict;
        };
        await expect(stopped(untilAborted(() => 'paid'))).resolves.toEqual({ kind: 'success', result: 'paid' });
        await expect(stopped(untilAborted((reason) => Promise.reject(reason)))).resolves.toEqual(failure(expect.stringMatching(/unknown whether/)));
        await expect(stopped(ignoreTheSignal)).resolves.toEqual(failure(expect.stringMatching(/unknown whether/)));
    });

    test('a timeout stays a timeout', async () => {
        const { runner, run } = setup({ timeout: 1000, run: ignoreTheSignal });
        const verdict = run();
        await jest.advanceTimersByTimeAsync(1000);
        runner.abort('the server is stopping');
        runner.giveUp();
        await expect(verdict).resolves.toEqual(failure('timed out after 1000ms'));
    });

    test('does not wait for the results of the step before', async () => {
        const { runner, run } = setup();
        const verdict = run({ results: () => new Promise(() => undefined) });
        await jest.advanceTimersByTimeAsync(0);
        runner.giveUp();
        await expect(verdict).resolves.toEqual({ kind: 'back' });
    });
});

test('a task that this version does not know is put off for a day', async () => {
    const { lines, run } = setup();
    const waits: number[] = [];
    let forMs = 0;
    while (waits.length < 1000) {
        const verdict = await run({ name: 'mail.sendAll', unknown: async () => ({ forMs, times: waits.length }) });
        if (verdict.kind !== 'later') {
            expect(verdict).toEqual(failure(expect.stringMatching(/there is no task "mail\.sendAll"/)));
            break;
        }
        waits.push(verdict.delayMs);
        forMs += verdict.delayMs;
    }
    expect(waits.slice(0, 9)).toEqual([10, 10, 20, 40, 80, 160, 320, 600, 600].map((seconds) => seconds * 1000));
    expect(forMs).toBeGreaterThanOrEqual(24 * HOUR);
    expect(forMs).toBeLessThan(24 * HOUR + 10 * MINUTE);
    expect(lines.at('Warn')).toEqual([expect.stringMatching(/there is no task "mail\.sendAll" in this version/)]);
});

test('the time in which no process has looked at a task that it does not know hardly counts', async () => {
    const { run } = setup();
    const afterTheWeekend = { forMs: 3 * 24 * HOUR, times: 2 };
    await expect(run({ name: 'mail.sendAll', unknown: async () => afterTheWeekend })).resolves.toEqual({ kind: 'later', delayMs: 10 * MINUTE });
});

describe('progress', () => {
    /** Runs a task whose progress is saved only when the test lets it. */
    function slowly(report: (progress: TaskContext['progress']) => unknown) {
        const saves: { value: unknown; done: () => void; fail: (error: Error) => void }[] = [];
        const saveProgress = (value: unknown) =>
            new Promise<void>((resolve, reject) => void saves.push({ value, done: resolve, fail: reject }));
        const { lines, run } = setup({ run: (_data, { progress }) => report(progress) });
        const settled = jest.fn();
        void run({ saveProgress }).then(settled);
        return { saves, settled, lines };
    }

    test('is saved one after the other, the newest wins, and the end waits for it', async () => {
        const { saves, settled } = slowly((progress) => {
            for (let percent = 1; percent <= 5; percent++) void progress(percent);
        });
        await jest.advanceTimersByTimeAsync(0);
        expect(saves.map(({ value }) => value)).toEqual([1]);
        saves[0].done();
        await jest.advanceTimersByTimeAsync(0);
        expect(saves.map(({ value }) => value)).toEqual([1, 5]);
        expect(settled).not.toHaveBeenCalled();
        saves[1].done();
        await jest.advanceTimersByTimeAsync(0);
        expect(settled).toHaveBeenCalledWith({ kind: 'success', result: null });
    });

    test('can be awaited, and keeps the value of the moment it was called', async () => {
        const reported = { done: 1 };
        const { saves, settled } = slowly(async (progress) => {
            void progress(0);
            const saved = progress(reported);
            reported.done = 99;
            await saved;
            return 'after';
        });
        for (let i = 0; i < 2; i++) {
            await jest.advanceTimersByTimeAsync(0);
            expect(settled).not.toHaveBeenCalled();
            saves[i].done();
        }
        await jest.advanceTimersByTimeAsync(0);
        expect(saves[1].value).toEqual({ done: 1 });
        expect(settled).toHaveBeenCalledWith({ kind: 'success', result: 'after' });
    });

    test('never makes the task fail', async () => {
        const { saves, settled, lines } = slowly(async (progress) => {
            await progress({ at: new Date() });
            await progress(50);
        });
        await jest.advanceTimersByTimeAsync(0);
        saves[0].fail(new Error('connection lost'));
        await jest.advanceTimersByTimeAsync(0);
        expect(settled).toHaveBeenCalledWith({ kind: 'success', result: null });
        expect(lines.at('Warn')).toEqual([
            expect.stringMatching(/mail\.send \(id-1\): progress\.at is a Date/),
            expect.stringMatching(/mail\.send \(id-1\): its progress could not be saved/),
        ]);
    });

    test('holds up the task for 5 seconds at most, and not again, while the broker is away', async () => {
        const passed: number[] = [];
        const { saves, settled } = slowly(async (progress) => {
            for (let percent = 1; percent <= 3; percent++) {
                await progress(percent);
                passed.push(percent);
            }
        });
        await jest.advanceTimersByTimeAsync(TIMING.callMs - 1);
        expect(passed).toEqual([]);
        await jest.advanceTimersByTimeAsync(1);
        expect(passed).toEqual([1, 2, 3]);
        expect(settled).not.toHaveBeenCalled(); // its end could not be recorded either
        saves[0].done();
        await jest.advanceTimersByTimeAsync(0);
        saves[1].done();
        await jest.advanceTimersByTimeAsync(0);
        expect(saves.map(({ value }) => value)).toEqual([1, 3]);
        expect(settled).toHaveBeenCalledWith({ kind: 'success', result: null });
    });

    test('says once that it cannot be saved, however often that happens', async () => {
        const { lines, run } = setup({
            run: async (_data, { progress }) => {
                for (let percent = 1; percent <= 100; percent++) await progress(percent);
            },
        });
        await run({ saveProgress: () => Promise.reject(new Error('connection lost')) });
        expect(lines.at('Warn')).toEqual([expect.stringMatching(/its progress could not be saved/)]);
    });

    test('is ignored after the end', async () => {
        let late!: TaskContext['progress'];
        const { saves, settled } = slowly((progress) => void (late = progress));
        await jest.advanceTimersByTimeAsync(0);
        await late(100);
        expect(settled).toHaveBeenCalled();
        expect(saves).toHaveLength(0);
    });
});

describe('the steps before', () => {
    const previous = async (results: StepResults) => {
        const run = jest.fn();
        await setup({ run }).run({ results: async () => results });
        return run.mock.calls[0][1].previous;
    };

    test('one step gives its result, a group a list in its order', async () => {
        await expect(previous({ values: { p: { url: 'x' } }, failures: {} })).resolves.toEqual({ url: 'x' });
        await expect(previous({ values: { p: null }, failures: {} })).resolves.toBeNull();
        const values = Object.fromEntries([10, 9, 2, 0, 1, 3, 4, 5, 6, 7, 8].map((index) => [index, `page ${index}`]));
        await expect(previous({ values, failures: {} })).resolves.toEqual(Array.from({ length: 11 }, (_, index) => `page ${index}`));
        await expect(previous({ values: { 0: null }, failures: {} })).resolves.toEqual([null]);
    });

    test('counts as a failed attempt if they cannot be read', async () => {
        const results = () => Promise.reject(new Error('gone'));
        await expect(setup({ retries: 1 }).run({ results })).resolves.toEqual(retry(expect.any(Number), 'gone'));
    });

    test('the end of a group is the list of results, or the reasons why some failed', async () => {
        const { run } = setup();
        const end = (results: StepResults) => run({ name: '(group)', data: null, results: async () => results });
        await expect(end({ values: { 1: 'b', 0: 'a' }, failures: {} })).resolves.toEqual({ kind: 'success', result: ['a', 'b'] });
        await expect(end({ values: {}, failures: {} })).resolves.toEqual({ kind: 'success', result: [] });
        await expect(end({ values: { 1: 'b' }, failures: { 0: 'mail.send: no such host' } })).resolves.toEqual(
            failure('1 of 2 tasks failed: mail.send: no such host'),
        );
        const failures = { 0: 'a: x', 1: 'a: x', 2: 'b: y', 3: 'c: z', 4: 'd: w' };
        await expect(end({ values: {}, failures })).resolves.toEqual(failure('5 of 5 tasks failed: a: x; b: y; c: z; …'));
    });
});
