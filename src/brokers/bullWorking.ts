import type { Job, Processor, Queue, Worker, WorkerOptions } from 'bullmq';
import type { Settings } from '../definition';
import { NoRetry } from '../errors';
import type { Log } from '../log';
import { GROUP } from '../runner';
import type { ActiveJob, StepResults, Verdict } from '../runner';
import { messageOf, storableText, toError } from '../thrown';
import { TIMING } from '../timing';
import { pause, within } from '../wait';
import { NOT_RUN, slotOf, userId } from './broker';
import type { Working } from './broker';
import type { Marks, Opened } from './bullmq';
import { loadBullMQ } from './drivers';
import type { Health, Link } from './link';

/** How often a task may take its process with it. */
const MAX_DEATHS = 3;
export const DIED = `given up: the process that ran it died or lost the broker ${MAX_DEATHS + 1} times`;

/** A dashboard shows them. */
const KEPT_STACKS = 10;
const MAX_STACK = 5000;

interface Parts {
    /** The queues to work on, with their names in the broker. */
    readonly names: ReadonlyMap<string, string>;
    readonly link: Link;
    /** Resolves when the broker can be used for the first time, however long that takes. */
    readonly opened: Promise<Opened>;
    readonly settings: Settings;
    readonly health: Health;
    readonly log: Log;
    readonly run: (job: ActiveJob) => Promise<Verdict>;
    readonly removeExpired: (queue: string) => Promise<void>;
    /** It needs no connection any more. */
    readonly ended: () => void;
}

/** One BullMQ worker for each queue. Translates between them and the runner. */
export class BullWorking implements Working {
    private readonly loops: Promise<void>[];
    private readonly workers = new Set<Worker>();
    private connection: ReturnType<Link['openWorking']> | undefined;
    /** Tasks that are running, or whose end is being recorded. */
    private busy = 0;
    private idleAgain: (() => void)[] = [];
    private halted = false;
    private readonly halting: Promise<void>;
    private sayHalt!: () => void;
    private closed = false;
    /** While there is no connection, nothing else would keep a process running that has no server. */
    private readonly sweeper = setInterval(() => void this.sweep(), TIMING.sweepMs);
    private sweeping = false;

    constructor(private readonly parts: Parts) {
        this.halting = new Promise((resolve) => (this.sayHalt = resolve));
        this.loops = [...parts.names.keys()].map((queue) => this.keepWorking(queue));
    }

    /**
     * Not `worker.close()`: from then on BullMQ no longer repeats what it could not record, and a task that
     * has ended while the connection broke would be marked as failed.
     */
    halt(): void {
        this.halted = true;
        this.sayHalt();
        for (const worker of this.workers) worker.pause().catch(() => undefined); // waits for the running tasks
    }

    idle(): Promise<void> {
        return new Promise((resolve) => (this.busy === 0 ? resolve() : this.idleAgain.push(resolve)));
    }

    /** By force, so that nothing is recorded any more: what has not been handed back by now is run again when its lock has expired. */
    async close(): Promise<void> {
        await within(TIMING.closeMs, Promise.all(this.loops)); // a task can still be on its way, and is handed back
        this.closed = true;
        clearInterval(this.sweeper);
        for (const worker of this.workers) worker.close(true).catch(() => undefined);
        this.connection?.close();
        this.parts.ended();
    }

    /** BullMQ removes old records only when another task of the same queue ends in the same way. */
    private async sweep(): Promise<void> {
        if (this.halted || this.sweeping) return;
        this.sweeping = true;
        for (const queue of this.parts.names.keys()) await this.parts.removeExpired(queue);
        this.sweeping = false;
    }

    /** A worker that has no connection when it is made never recovers, so another one is made. */
    private async keepWorking(queue: string): Promise<void> {
        const { health } = this.parts;
        while (!this.halted) {
            await Promise.race([this.connected(), this.halting]);
            if (this.halted) return;
            let worker: Worker | undefined;
            try {
                worker = this.createWorker(queue);
                this.workers.add(worker);
                await Promise.race([worker.waitUntilReady(), this.halting]);
                if (this.halted) return;
                await worker.run(); // until `halt()`
            } catch (error) {
                health.bad(toError(error));
            }
            if (this.halted) return;
            if (worker) {
                this.workers.delete(worker);
                worker.close(true).catch(() => undefined);
            }
            await pause(TIMING.recordAgainMs);
        }
    }

    private async connected(): Promise<void> {
        const { opened, link } = this.parts;
        await opened;
        while (!this.halted && !(await link.usable())) await pause(TIMING.recordAgainMs);
    }

    private createWorker(queue: string): Worker {
        const { names, link, settings, health, log } = this.parts;
        const { concurrency, rateLimit } = settings.queues.get(queue)!;
        const { completedMs, failedMs } = settings.keep;
        const options: Omit<WorkerOptions, 'connection'> = {
            autorun: false,
            concurrency,
            ...(rateLimit && { limiter: { max: rateLimit.max, duration: rateLimit.perMs } }),
            lockDuration: TIMING.lockMs,
            stalledInterval: TIMING.stalledCheckMs,
            maxStalledCount: MAX_DEATHS,
            runRetryDelay: TIMING.recordAgainMs,
            removeOnComplete: { age: Math.ceil(completedMs / 1000) },
            removeOnFail: { age: Math.ceil(failedMs / 1000) },
        };
        const connection = (this.connection ??= link.openWorking(names.size));
        const process = (job: Job, token?: string) => this.process(job, token!);
        const worker = makeWorker(names.get(queue)!, process, { ...options, ...connection.options }, link.backend);

        const { processJob } = worker;
        worker.processJob = async (job, ...rest) => {
            this.busy++;
            try {
                if (job.deferredFailure) await this.explain(job);
                return await processJob.call(worker, job, ...rest);
            } finally {
                if (--this.busy === 0) for (const resolve of this.idleAgain.splice(0)) resolve();
            }
        };
        worker.on('completed', () => health.good());
        worker.on('failed', () => health.good());
        worker.on('stalled', (id) => {
            log.write('Warn', `${titleOf(id)}: the process that ran it died or lost the broker, so another one takes it over`);
        });
        worker.on('error', (error) => {
            if (link.failureOf(error) !== 'refused') return health.bad(error);
            log.sometimes('Warn', `error of ${queue}`, 30_000, `queue "${queue}": ${messageOf(error)}`);
        });
        return worker;
    }

    /** Runs a task and passes on the verdict. BullMQ records what this returns or throws. */
    private async process(job: Job, token: string): Promise<unknown> {
        const { DelayedError, UnrecoverableError, WaitingError } = loadBullMQ();
        const verdict = await this.parts.run(this.toActive(job));
        switch (verdict.kind) {
            case 'success':
                return verdict.result;
            case 'failure':
                throw this.asStored(new UnrecoverableError(), job, verdict.error);
            case 'retry':
                // The worker decides, not whoever has added the task. BullMQ reads this after the error, and does not store it.
                job.opts.attempts = job.attemptsMade + 2;
                job.opts.backoff = { type: 'fixed', delay: verdict.delayMs };
                throw this.asStored(new Error(), job, verdict.error);
            case 'back':
                await this.move(job, () => job.moveToWait(token));
                await this.move(job, () => job.changePriority({ priority: 0, lifo: true })); // PostgreSQL puts it at the end
                throw new WaitingError();
            case 'later':
                await this.move(job, () => job.moveToDelayed(Date.now() + verdict.delayMs, token));
                throw new DelayedError();
        }
    }

    private toActive(job: Job): ActiveJob {
        const { noData, steps }: Partial<Marks> = (job.opts as { kusto?: Marks }).kusto ?? {};
        return {
            id: userId(job.name, job.id!),
            name: job.name,
            data: noData ? null : job.data,
            attempt: job.attemptsMade + 1,
            unknown: () => this.unknown(job).catch(() => ({ forMs: 0, times: 0 })),
            interrupted: () => this.wasInterrupted(job).catch(() => true),
            results: async () => {
                if (steps === 0) return { values: {}, failures: {} };
                const results = await this.untilAnswered(() => resultsBefore(job));
                const missing = (steps ?? 0) - Object.keys(results.values).length - Object.keys(results.failures).length;
                if (missing <= 0) return results;
                // Somebody has removed a step, for example in a dashboard. BullMQ then no longer waits for it.
                throw new NoRetry(`${missing} of ${steps} results of the steps before it are missing`);
            },
            saveProgress: (value) => job.updateProgress(value as object),
        };
    }

    /**
     * BullMQ counts how often this has happened, and the count stays when somebody lets a failed task run again in a
     * dashboard. So each time is noted in the log of the task, which a dashboard shows as well.
     */
    private async wasInterrupted(job: Job): Promise<boolean> {
        if (job.stalledCounter === 0) return false;
        const note = `the process that ran it died or lost the broker (${job.stalledCounter})`;
        if ((await this.notesOn(job)).includes(note)) return false;
        await this.untilAnswered(() => job.log(note));
        return true;
    }

    /** The time and the start are noted there as well, because BullMQ counts all starts, also those of the attempts before. */
    private async unknown(job: Job): Promise<{ forMs: number; times: number }> {
        const title = `attempt ${job.attemptsMade + 1} waits for a process that knows the task since `;
        let note = (await this.notesOn(job)).find((line) => line.startsWith(title));
        if (!note) {
            const first = `${title}${new Date().toISOString()}, start ${job.attemptsStarted}`;
            await this.untilAnswered(() => job.log(first));
            note = first;
        }
        const [since, start] = note.slice(title.length).split(', start ');
        return { forMs: Date.now() - Date.parse(since), times: job.attemptsStarted - Number(start) };
    }

    private async notesOn(job: Job): Promise<string[]> {
        const { logs } = await this.untilAnswered(async () => (await this.queueNamed(job.queueName))!.getJobLogs(job.id!));
        return logs;
    }

    /**
     * With a text that every broker can store, and with neither a name nor a message that means something to
     * BullMQ: it records nothing for one of them, and starts the task again at once, without end.
     */
    private asStored(error: Error, job: Job, reason: Error): Error {
        const message = storableText(messageOf(reason));
        job.opts.stackTraceLimit = KEPT_STACKS;
        error.message = message === loadBullMQ().RATE_LIMIT_ERROR ? `Error: ${message}` : message;
        error.stack = storableText(reason.stack ?? '', MAX_STACK);
        return error;
    }

    /** An error here must not reach BullMQ, which would mark the task as failed. It is run again when its lock has expired. */
    private async move(job: Job, call: () => Promise<unknown>): Promise<void> {
        try {
            await this.untilAnswered(call);
        } catch (error) {
            this.parts.log.write('Debug', `${titleOf(job.id!)}: could not be handed back`, toError(error));
        }
    }

    private async untilAnswered<T>(ask: () => Promise<T>): Promise<T> {
        for (;;) {
            try {
                return await ask();
            } catch (error) {
                if (this.closed || this.parts.link.failureOf(error) === 'refused') throw error;
                await pause(TIMING.recordAgainMs);
            }
        }
    }

    /** BullMQ fails this task without running it, and only says which step before it has failed. */
    private async explain(job: Job): Promise<void> {
        const { log } = this.parts;
        const [, name, id] = /^child (?:bull:)?([^:]+):(.+) failed$/.exec(job.deferredFailure) ?? [];
        if (id === undefined) {
            job.deferredFailure = DIED;
            return log.write('Error', `${titleOf(job.id!)}: ${DIED}`);
        }
        const step = await this.untilAnswered(async () => (await this.queueNamed(name))?.getJob(id)).catch(() => undefined);
        // Without a reason if its record is gone, or if somebody has started it again since.
        job.deferredFailure = NOT_RUN + (step?.failedReason ? firstReason(step.name, step.failedReason) : nameOf(id));
        log.write('Warn', `${titleOf(job.id!)}: ${job.deferredFailure}`);
    }

    /** By its name in the broker. */
    private async queueNamed(name: string): Promise<Queue | undefined> {
        const { queues } = await this.parts.opened;
        return [...queues.values()].find((queue) => queue.name === name);
    }
}

/** BullMQ connects before it checks the options. If it then refuses them, nobody else would close that connection. */
function makeWorker(name: string, process: Processor, options: WorkerOptions<any>, open: Link['backend']): Worker {
    const { Worker } = loadBullMQ();
    const opened: ReturnType<typeof open>[] = [];
    try {
        return new Worker(name, process, options, (...args) => {
            opened.push(open(...args));
            return opened[0];
        }) as Worker;
    } catch (error) {
        for (const backend of opened) backend.close(true).catch(() => undefined);
        throw error;
    }
}

async function resultsBefore(job: Job): Promise<StepResults> {
    const values = Object.entries(await job.getChildrenValues());
    const failures = job.name === GROUP ? Object.entries(await job.getIgnoredChildrenFailures()) : [];
    return {
        values: Object.fromEntries(values.map(([key, value]) => [slotOf(key), value])),
        failures: Object.fromEntries(failures.map(([key, reason]) => [slotOf(key), firstReason(nameOf(key), reason)])),
    };
}

/** Which task failed first, and why. */
function firstReason(name: string, reason: string): string {
    if (reason.startsWith(NOT_RUN)) return reason.slice(NOT_RUN.length);
    return name === GROUP ? reason : `${name}: ${reason}`;
}

/** Of the task in a key or an id. A key is the queue, a colon and the id, and an id begins with the name of the task and a slash. */
const nameOf = (key: string): string => key.slice(key.lastIndexOf(':') + 1).split('/')[0];

function titleOf(stored: string): string {
    const name = nameOf(stored);
    return `${name} (${userId(name, stored)})`;
}
