import type { TaskSettings } from './definition';
import { DAY } from './duration';
import { NoRetry, Retry } from './errors';
import { jsonProblem } from './json';
import type { Log } from './log';
import { toError } from './thrown';
import { TIMING } from './timing';
import type { TaskContext, TaskLog } from './types';
import { within } from './wait';

/** The name of the job that waits for the members of a `group`. No task can have it. */
export const GROUP = '(group)';

/** What the steps before a job have left, by the end of their ids: `p` is the step before, `0`, `1`, … are the members of a group. */
export interface StepResults {
    values: Record<string, unknown>;
    /** Why members of a group failed, with the name of the task. */
    failures: Record<string, string>;
}

/** A job as the broker hands it over. */
export interface ActiveJob {
    readonly id: string;
    readonly name: string;
    readonly data: unknown;
    /** 1 plus the attempts that failed before. */
    readonly attempt: number;
    /** How long ago it first came to a process that did not know the task, and how often it has come to one since. */
    unknown(): Promise<{ forMs: number; times: number }>;
    /** Whether the process that had started it died, or lost the broker. For each time that happens it says so once. */
    interrupted(): Promise<boolean>;
    results(): Promise<StepResults>;
    saveProgress(value: unknown): Promise<void>;
}

/** What the broker is to record. `back`: as if it had not been started. `later`: the same after a delay. */
export type Verdict =
    | { kind: 'success'; result: unknown }
    | { kind: 'retry'; delayMs: number; error: Error }
    | { kind: 'failure'; error: Error }
    | { kind: 'back' }
    | { kind: 'later'; delayMs: number };

/** Runs what a broker hands over, and decides what becomes of it. Knows nothing about brokers. */
export class Runner {
    private readonly attempts = new Set<Attempt>();
    private closed = false;

    constructor(
        private readonly tasks: ReadonlyMap<string, TaskSettings>,
        private readonly log: Log,
    ) {}

    /** Never rejects. */
    async run(job: ActiveJob): Promise<Verdict> {
        const task = job.name === GROUP ? END_OF_GROUP : this.tasks.get(job.name);
        if (task?.once && (await job.interrupted())) {
            const error = new Error('unknown whether it has ended: the process that ran it died or lost the broker');
            this.log.write('Error', `${task.name} (${job.id}): not run again, it is a \`once\` task`, error);
            return { kind: 'failure', error };
        }
        if (this.closed) return { kind: 'back' };
        if (!task) return this.putOff(job);
        const attempt = new Attempt(task, job, this.log);
        this.attempts.add(attempt);
        const verdict = await attempt.verdict;
        this.attempts.delete(attempt);
        return verdict;
    }

    /** From now on everything goes back. What is running can end. */
    takeNoMore(): void {
        this.closed = true;
    }

    /** Ask everything that is running to end. */
    abort(message: string): void {
        for (const attempt of this.attempts) attempt.abort('stop', message);
    }

    /** Decide now about everything that has not ended. */
    giveUp(): void {
        for (const attempt of this.attempts) attempt.giveUp();
    }

    /** What has not ended, for the log. */
    get running(): string[] {
        return [...this.attempts].map(({ title }) => title);
    }

    /** During a deployment an old version can get a task that only the new one knows. */
    private async putOff(job: ActiveJob): Promise<Verdict> {
        const { id, name } = job;
        const { unknownFirstMs, unknownMostMs, unknownInAllMs } = TIMING;
        const { forMs, times } = await job.unknown();
        // Not after a time in which no process was running that could have looked at it.
        if (forMs >= unknownInAllMs && times * unknownMostMs >= unknownInAllMs) {
            const error = new Error(`there is no task "${name}" in any version that is running`);
            this.log.write('Error', `${name} (${id}): given up`, error);
            return { kind: 'failure', error };
        }
        const message = `there is no task "${name}" in this version, so it waits for a process that has it`;
        this.log.sometimes('Warn', `unknown ${name}`, unknownMostMs, message);
        return { kind: 'later', delayMs: Math.min(Math.max(forMs, unknownFirstMs), unknownMostMs) }; // twice as long each time
    }
}

/** What a function did: it returned, it threw, or it has not ended. */
type Outcome = { value: unknown } | { thrown: unknown } | undefined;

/**
 * One attempt, until its verdict is known. Nothing can stop a function from outside, so the verdict
 * can come before the function has ended. What it does after that no longer counts.
 */
class Attempt {
    readonly title: string;
    readonly verdict: Promise<Verdict>;

    private answer!: (verdict: Verdict) => void;
    private decided: Verdict | undefined;
    /** The function has been called. Before that, the results of the steps before are read. */
    private started = false;
    private startedAt = performance.now();
    private aborted: 'timeout' | 'stop' | undefined;
    private readonly controller = new AbortController();
    private timer: NodeJS.Timeout | undefined;
    private unsaved: { value: unknown } | undefined;
    private saving: Promise<void> | undefined;
    /** The same, but not for longer than a task may be held up. */
    private saved: Promise<void> = Promise.resolve();
    private hasComplained = false;

    constructor(
        private readonly task: TaskSettings,
        private readonly job: ActiveJob,
        private readonly log: Log,
    ) {
        this.title = `${task.name} (${job.id})`;
        this.verdict = new Promise((resolve) => (this.answer = resolve));
        void this.work();
    }

    abort(by: 'timeout' | 'stop', message: string): void {
        if (this.decided || this.aborted) return;
        this.aborted = by;
        const reason = new Error(message);
        reason.name = by === 'timeout' ? 'TimeoutError' : 'AbortError';
        this.controller.abort(reason);
    }

    /** Answer now: without the end of the function, or without its last progress being saved. */
    giveUp(): void {
        if (!this.decided && this.started) this.say('Warn', 'still running, it does not react to `signal`');
        this.answer((this.decided ??= this.judge(undefined)));
    }

    private async work(): Promise<void> {
        let outcome: Outcome;
        try {
            const results = await this.job.results();
            if (this.decided) return;
            outcome = { value: await this.call(results) };
        } catch (thrown) {
            outcome = { thrown };
        }
        if (this.decided) return this.started ? this.say('Warn', `ended at last, ${this.elapsed()}ms after it started`) : undefined;
        this.decided = this.judge(outcome);
        await this.saving;
        this.answer(this.decided);
    }

    private call(results: StepResults): unknown {
        const { run, timeoutMs } = this.task;
        const { id, attempt, data } = this.job;
        this.started = true;
        this.startedAt = performance.now();
        if (timeoutMs === undefined) this.warnAfter(TIMING.longRunMs, 0);
        else this.timer = setTimeout(() => this.expire(timeoutMs), timeoutMs);
        this.say('Debug', `started, attempt ${attempt}`);
        const context: TaskContext = {
            id,
            attempt,
            previous: this.task === END_OF_GROUP ? results : previousOf(results),
            signal: this.controller.signal,
            progress: this.progress,
            log: this.log.target as TaskLog,
        };
        return run(data === null ? undefined : data, context);
    }

    private expire(timeoutMs: number): void {
        this.abort('timeout', `timed out after ${timeoutMs}ms`);
        this.timer = setTimeout(() => this.giveUp(), TIMING.timeoutGraceMs);
    }

    private warnAfter(ms: number, before: number): void {
        this.timer = setTimeout(() => {
            const total = before + ms;
            this.say('Warn', `has been running for ${Math.round(total / 60_000)} minutes; a \`timeout\` would limit that`);
            this.warnAfter(Math.min(total, DAY), total);
        }, ms);
    }

    private judge(outcome: Outcome): Verdict {
        clearTimeout(this.timer);
        if (this.aborted === 'timeout') return this.fail(this.timeoutError(outcome));
        if (this.aborted === 'stop' || !outcome) return this.stopped(outcome);
        return 'thrown' in outcome ? this.fail(outcome.thrown) : this.succeed(outcome.value);
    }

    /** A function that returns after the abort may be done or may have broken off. So it is run again, if that is allowed. */
    private stopped(outcome: Outcome): Verdict {
        if (!this.task.once || !this.started) {
            this.say('Warn', `aborted after ${this.elapsed()}ms because the server is stopping, goes back to the queue`);
            return { kind: 'back' };
        }
        if (outcome && 'value' in outcome) return this.succeed(outcome.value);
        return this.fail(new NoRetry('unknown whether it has ended: it was aborted because the server stopped', { cause: outcome?.thrown }));
    }

    /** What the function threw after the end of its time is only interesting if it is not just that coming back. */
    private timeoutError(outcome: Outcome): Error {
        const reason = this.controller.signal.reason as Error;
        const thrown = outcome && 'thrown' in outcome ? outcome.thrown : undefined;
        const known = thrown === undefined || thrown === reason || /^(Abort|Timeout)Error$/.test(toError(thrown).name);
        const error = new Error(reason.message, known ? undefined : { cause: thrown });
        error.name = 'TimeoutError';
        return error;
    }

    private succeed(value: unknown): Verdict {
        const result = value === undefined ? null : value;
        const problem = jsonProblem(result, 'result');
        if (problem) return this.fail(new NoRetry(`the work is done, but ${problem}`));
        this.say('Info', `done in ${this.elapsed()}ms`);
        return { kind: 'success', result };
    }

    private fail(thrown: unknown): Verdict {
        const { retries, retryDelayMs, once } = this.task;
        const { attempt } = this.job;
        const error = toError(thrown);
        const ms = this.elapsed();
        if (attempt <= retries && !(error instanceof NoRetry)) {
            const delayMs = (error instanceof Retry ? error.countdownMs : undefined) ?? usualDelay(retryDelayMs, attempt);
            this.say('Warn', `attempt ${attempt} of ${retries + 1} failed after ${ms}ms, the next in ${delayMs}ms`, error);
            return { kind: 'retry', delayMs, error };
        }
        this.say('Error', retries > 0 ? `attempt ${attempt} of ${retries + 1} failed after ${ms}ms, giving up` : `failed after ${ms}ms`, error);
        if (!(error instanceof Retry)) return { kind: 'failure', error };
        const why = once ? 'it is a `once` task' : retries > 0 ? `its ${retries} retries are used up` : 'it has no `retries`';
        return { kind: 'failure', error: new Error(`${error.message} (it asked for another try, but ${why})`, { cause: error }) };
    }

    /** Never rejects, and never takes long: a task must not fail because of its progress, nor run into its `timeout`. */
    private readonly progress = (value: unknown): Promise<void> => {
        if (this.decided) return Promise.resolve();
        const problem = jsonProblem(value, 'progress');
        if (problem) {
            this.say('Warn', problem);
            return Promise.resolve();
        }
        this.unsaved = { value: JSON.parse(JSON.stringify(value)) };
        if (!this.saving) {
            this.saving = this.save();
            this.saved = within(TIMING.callMs, this.saving);
        }
        return this.saved;
    };

    /** One at a time, because a broker can mix up the order, and only the newest, because a loop can be faster than the broker. */
    private async save(): Promise<void> {
        while (this.unsaved) {
            const { value } = this.unsaved;
            this.unsaved = undefined;
            try {
                await this.job.saveProgress(value);
            } catch (error) {
                if (!this.hasComplained) this.say('Warn', 'its progress could not be saved', toError(error));
                this.hasComplained = true;
            }
        }
        this.saving = undefined;
    }

    private elapsed(): number {
        return Math.round(performance.now() - this.startedAt);
    }

    private say(level: 'Debug' | 'Info' | 'Warn' | 'Error', message: string, error?: Error): void {
        this.log.write(level, `${this.title}: ${message}`, error);
    }
}

/** Twice as long each time, and shortened by up to half, so that tasks that failed together do not come back together. */
function usualDelay(retryDelayMs: number, attempt: number): number {
    const full = Math.min(retryDelayMs * 2 ** (attempt - 1), Math.max(retryDelayMs, TIMING.retryMostMs));
    return Math.round(full * (0.5 + Math.random() / 2));
}

/** `undefined` without a step before, its result after one step, and after a group the list of results. */
function previousOf({ values }: StepResults): unknown {
    if ('p' in values) return values.p;
    const list = inOrder(values);
    return list.length > 0 ? list : undefined;
}

function inOrder<T>(byIndex: Record<string, T>): T[] {
    return Object.keys(byIndex)
        .sort((a, b) => Number(a) - Number(b))
        .map((index) => byIndex[index]);
}

/** Its `previous` is all that the members have left. */
const END_OF_GROUP: TaskSettings = {
    name: GROUP,
    queue: '',
    retries: 0,
    retryDelayMs: 0,
    timeoutMs: undefined,
    once: false,
    run: (_data, { previous }) => {
        const { values, failures } = previous as StepResults;
        const reasons = inOrder(failures);
        if (reasons.length === 0) return inOrder(values);
        const different = [...new Set(reasons)];
        const shown = different.slice(0, 3).join('; ') + (different.length > 3 ? '; …' : '');
        throw new Error(`${reasons.length} of ${reasons.length + Object.keys(values).length} tasks failed: ${shown}`);
    },
};
