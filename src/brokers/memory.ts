import type { QueueConfig, Settings } from '../definition';
import { DAY } from '../duration';
import type { Log } from '../log';
import { GROUP } from '../runner';
import type { ActiveJob, StepResults, Verdict } from '../runner';
import { messageOf, storableText } from '../thrown';
import type { QueueCounts, TaskState, TaskStatus } from '../types';
import { hasExpired, NOT_RUN, slotOf, STEP_OF_MORE, storedId } from './broker';
import type { Broker, JobRef, NewJob, Working } from './broker';

interface Entry {
    readonly job: NewJob;
    readonly data: string;
    /** The task that waits for this one, and under which name it gets the result. */
    readonly parent: Entry | undefined;
    readonly slot: string;
    readonly before: Entry[];
    readonly results: StepResults;
    /** How many of `before` have not ended. */
    open: number;
    place: 'blocked' | 'delayed' | 'waiting' | 'active' | 'success' | 'failure';
    attempts: number;
    putOff: number;
    progress: unknown;
    result: string | undefined;
    error: string | null;
    /** What to tell the tasks that wait for this one: which task failed first, and why. */
    reason: string;
    readonly enqueuedAt: number;
    startedAt: number | undefined;
    finishedAt: number | undefined;
    timer: NodeJS.Timeout | undefined;
}

/** The tasks of one queue that wait for their turn. */
interface Line {
    readonly config: QueueConfig;
    readonly waiting: Entry[];
    active: number;
    /** The current period of the rate limit. */
    startsLeft: number;
    periodEnd: number;
    timer: NodeJS.Timeout | undefined;
}

/**
 * For development and tests: the same behaviour as a real broker, but only within this process and as
 * long as it lives. Everything passes through JSON here too, so that nothing works only in development.
 */
export class MemoryBroker implements Broker {
    readonly label = 'memory';
    private readonly entries = new Map<string, Entry>();
    private readonly lines: Map<string, Line>;
    /** In the order in which they ended, so the oldest are in front. */
    private readonly ended = { success: [] as Entry[], failure: [] as Entry[] };
    private run: ((job: ActiveJob) => Promise<Verdict>) | undefined;
    private active = 0;
    private idleAgain: (() => void)[] = [];

    constructor(
        private readonly settings: Settings,
        private readonly log: Log,
    ) {
        this.lines = new Map(
            [...settings.queues].map(([name, config]) => [
                name,
                { config, waiting: [], active: 0, startsLeft: 0, periodEnd: 0, timer: undefined },
            ]),
        );
    }

    connect(): void {
        // Nothing to connect to.
    }

    async add(job: NewJob): Promise<void> {
        if (!this.current(job)) this.insert(job, undefined);
    }

    async find(ref: JobRef): Promise<TaskStatus | null> {
        const entry = this.current(ref);
        if (!entry) return null;
        const { place, attempts, results, before, error, enqueuedAt, startedAt, finishedAt, result } = entry;
        const failed = Object.keys(results.failures).length;
        const stepsBefore = { done: Object.keys(results.values).length, failed, total: before.length };
        return {
            state: stateOf(entry),
            attempts,
            progress: place === 'blocked' || ref.name === GROUP ? stepsBefore : copy(entry.progress),
            result: result === undefined ? null : JSON.parse(result),
            error: place === 'success' ? null : error,
            enqueuedAt: new Date(enqueuedAt),
            startedAt: startedAt === undefined ? null : new Date(startedAt),
            finishedAt: finishedAt === undefined ? null : new Date(finishedAt),
        };
    }

    async remove(ref: JobRef, which: 'waiting' | 'ended'): Promise<boolean> {
        const entry = this.current(ref);
        if (!entry) return false;
        if (entry.parent) throw new Error(`[queue] ${ref.name} (${ref.id}) ${STEP_OF_MORE}`);
        const all = withStepsBefore(entry);
        if (hasEnded(entry) !== (which === 'ended') || all.some(({ place }) => place === 'active')) return false;
        for (const one of all) this.drop(one);
        return true;
    }

    async counts(queue: string): Promise<QueueCounts> {
        const counts = { waiting: 0, active: 0, delayed: 0, failed: 0 };
        for (const entry of this.entries.values()) {
            if (entry.job.queue !== queue || this.isExpired(entry)) continue;
            if (entry.place === 'failure') counts.failed++;
            else if (entry.place === 'waiting' || entry.place === 'active' || entry.place === 'delayed') counts[entry.place]++;
        }
        return counts;
    }

    async queues(): Promise<[]> {
        return [];
    }

    work(_queues: string[], run: (job: ActiveJob) => Promise<Verdict>): Working {
        this.run = run;
        for (const line of this.lines.values()) this.next(line);
        return {
            halt: () => {
                if (this.run === run) this.run = undefined;
            },
            idle: () => new Promise((resolve) => (this.active === 0 ? resolve() : this.idleAgain.push(resolve))),
            close: async () => undefined,
        };
    }

    stopped(): void {
        const left = [...this.entries.values()].filter((entry) => !hasEnded(entry)).length;
        if (left === 0) return;
        const tasks = left === 1 ? '1 task has' : `${left} tasks have`;
        this.log.write('Warn', `${tasks} not ended, and will be lost with this process: broker is 'memory'`);
    }

    private insert(job: NewJob, parent: Entry | undefined): Entry {
        const entry: Entry = {
            job,
            data: JSON.stringify(job.data),
            parent,
            slot: slotOf(job.id),
            before: [],
            results: { values: {}, failures: {} },
            open: job.before.length,
            place: 'blocked',
            attempts: 0,
            putOff: 0,
            progress: 0,
            result: undefined,
            error: null,
            reason: '',
            enqueuedAt: Date.now(),
            startedAt: undefined,
            finishedAt: undefined,
            timer: undefined,
        };
        this.entries.set(storedId(job), entry);
        for (const step of job.before) entry.before.push(this.insert(step, entry));
        if (entry.open === 0) this.enqueue(entry, job.delayMs);
        return entry;
    }

    private enqueue(entry: Entry, delayMs: number, inFront = false): void {
        if (delayMs > 0) {
            entry.place = 'delayed';
            const due = Date.now() + delayMs;
            const wait = (): void => {
                const left = due - Date.now();
                if (left <= 0) return this.enqueue(entry, 0);
                entry.timer = setTimeout(wait, Math.min(left, DAY)); // a timer cannot hold more than 24.8 days
                entry.timer.unref();
            };
            return wait();
        }
        entry.place = 'waiting';
        const line = this.lines.get(entry.job.queue)!;
        if (inFront) line.waiting.unshift(entry);
        else line.waiting.push(entry);
        this.next(line);
    }

    /** Start what can be started, but not before `delay()` has returned. */
    private next(line: Line): void {
        setImmediate(() => {
            while (this.run && line.active < line.config.concurrency && line.waiting.length > 0) {
                const waitMs = this.untilNextStart(line);
                if (waitMs > 0) {
                    clearTimeout(line.timer);
                    line.timer = setTimeout(() => this.next(line), waitMs);
                    line.timer.unref();
                    return;
                }
                line.startsLeft--;
                void this.start(line, line.waiting.shift()!, this.run);
            }
        });
    }

    private untilNextStart(line: Line): number {
        const { rateLimit } = line.config;
        if (!rateLimit) return 0;
        const now = performance.now();
        if (now >= line.periodEnd) {
            line.periodEnd = now + rateLimit.perMs;
            line.startsLeft = rateLimit.max;
        }
        return line.startsLeft > 0 ? 0 : line.periodEnd - now;
    }

    private async start(line: Line, entry: Entry, run: (job: ActiveJob) => Promise<Verdict>): Promise<void> {
        line.active++;
        this.active++;
        entry.place = 'active';
        entry.attempts++;
        entry.startedAt = Date.now();
        const verdict = await run({
            id: entry.job.id,
            name: entry.job.name,
            data: JSON.parse(entry.data),
            attempt: entry.attempts,
            putOff: entry.putOff,
            interrupted: async () => false,
            results: async () => copy(entry.results),
            saveProgress: async (value) => void (entry.progress = value),
        });
        line.active--;
        this.active--;
        this.record(entry, verdict);
        this.next(line);
        if (this.active === 0) for (const resolve of this.idleAgain.splice(0)) resolve();
    }

    private record(entry: Entry, verdict: Verdict): void {
        switch (verdict.kind) {
            case 'success':
                entry.result = JSON.stringify(verdict.result);
                return this.end(entry, 'success');
            case 'failure':
                entry.error = storableText(messageOf(verdict.error));
                entry.reason = entry.job.name === GROUP ? entry.error : `${entry.job.name}: ${entry.error}`;
                return this.end(entry, 'failure');
            case 'retry':
                entry.error = storableText(messageOf(verdict.error));
                return this.enqueue(entry, verdict.delayMs);
            case 'back':
                entry.attempts--;
                return this.enqueue(entry, 0, true);
            case 'later':
                entry.attempts--;
                entry.putOff++;
                return this.enqueue(entry, verdict.delayMs);
        }
    }

    private end(entry: Entry, place: 'success' | 'failure'): void {
        entry.place = place;
        entry.finishedAt = Date.now();
        const { parent, slot } = entry;
        if (parent?.place === 'blocked') {
            if (place === 'success') parent.results.values[slot] = JSON.parse(entry.result!);
            else parent.results.failures[slot] = entry.reason;
            parent.open--;
            if (place === 'failure' && !parent.job.gathers) {
                parent.error = parent.reason = entry.reason;
                this.log.write('Warn', `${parent.job.name} (${parent.job.id}): ${NOT_RUN}${entry.reason}`);
                this.end(parent, 'failure');
            } else if (parent.open === 0) {
                this.enqueue(parent, 0);
            }
        }
        const ended = this.ended[place];
        ended.push(entry);
        while (this.isExpired(ended[0])) this.drop(ended.shift()!);
    }

    private current(ref: JobRef): Entry | undefined {
        const entry = this.entries.get(storedId(ref));
        return entry && !this.isExpired(entry) ? entry : undefined;
    }

    private isExpired(entry: Entry): boolean {
        return hasExpired(stateOf(entry), entry.finishedAt, this.settings.keep);
    }

    private drop(entry: Entry): void {
        const key = storedId(entry.job);
        if (this.entries.get(key) !== entry) return; // removed before, and maybe added again since
        this.entries.delete(key);
        clearTimeout(entry.timer);
        const { waiting } = this.lines.get(entry.job.queue)!;
        if (entry.place === 'waiting') waiting.splice(waiting.indexOf(entry), 1);
    }
}

const hasEnded = ({ place }: Entry): boolean => place === 'success' || place === 'failure';

function stateOf({ place, attempts }: Entry): TaskState {
    if (place === 'success' || place === 'failure') return place;
    if (place === 'active') return 'started';
    return attempts > 0 ? 'retry' : 'pending';
}

function withStepsBefore(entry: Entry): Entry[] {
    return [entry, ...entry.before.flatMap(withStepsBefore)];
}

const copy = <T>(value: T): T => JSON.parse(JSON.stringify(value));
