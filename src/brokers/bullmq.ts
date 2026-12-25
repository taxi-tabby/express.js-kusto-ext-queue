import type { FlowJob, FlowProducer, Job, Queue } from 'bullmq';
import type { EventEmitter } from 'events';
import type { BrokerSettings, Settings } from '../definition';
import { HOUR } from '../duration';
import { BrokerError } from '../errors';
import type { Log } from '../log';
import { GROUP } from '../runner';
import type { ActiveJob, Verdict } from '../runner';
import { messageOf, toError } from '../thrown';
import { TIMING } from '../timing';
import type { QueueCounts, TaskState, TaskStatus } from '../types';
import { pause, within } from '../wait';
import { hasExpired, isEnd, NOT_RUN, STEP_OF_MORE, storedId } from './broker';
import type { Broker, JobRef, NewJob, Working } from './broker';
import { BullWorking, DIED } from './bullWorking';
import { loadBullMQ } from './drivers';
import { Health } from './link';
import type { Link } from './link';
import { PostgresLink } from './postgres';
import { RedisLink } from './redis';

/** The pause before a call is repeated. */
const AGAIN_MS = 50;

/** How many times `TIMING.recordAgainMs` can lie between two tries to reach a broker that has never been there. */
const MOST_PAUSES = 10;

/** What a broker may take for each step of a big group. PostgreSQL on a small computer needs about half a millisecond. */
const STEP_MS = 5;

const NO_ANSWER = new Error('no answer in time');

/** What BullMQ needs for adding and asking. The queues are found by their names without the namespace. */
export interface Opened {
    readonly flows: FlowProducer;
    readonly queues: ReadonlyMap<string, Queue>;
}

/** Kept among the options of a job, because BullMQ has no place for it. */
export interface Marks {
    /** It was added without data. PostgreSQL would return an empty object. */
    readonly noData?: true;
    /** How many steps come directly before it. Without any, nobody has to ask for results, which makes a small task a fifth faster. */
    readonly steps: number;
}

/** What the error of a call says, and what it may take. */
interface Call {
    readonly failed: string;
    /** If the connection was lost before the answer came. */
    readonly unknown?: string;
    readonly taskId?: string;
    /** For an answer that needs time even if the broker is well. */
    readonly extraMs?: number;
}

interface Found {
    readonly job: Job;
    readonly stored: string;
    readonly state: TaskState;
    readonly expired: boolean;
}

/** Keeps the tasks in Redis or PostgreSQL, by means of BullMQ. */
export class BullBroker implements Broker {
    readonly label: string;
    private readonly health: Health;
    private link: Link | undefined;
    private opened: Opened | undefined;
    private readonly whenOpened: Promise<Opened>;
    private sayOpened!: (opened: Opened) => void;
    private opening = false;
    /** Shifts that have not ended, and calls that wait for an answer. */
    private shifts = 0;
    private calls = 0;
    /** Somebody has the queues of BullMQ, and may use them at any time. */
    private handedOut = false;

    constructor(
        private readonly broker: BrokerSettings,
        private readonly settings: Settings,
        private readonly log: Log,
    ) {
        this.label = broker.label;
        this.health = new Health(broker.label, log);
        this.whenOpened = new Promise((resolve) => (this.sayOpened = resolve));
    }

    async add(job: NewJob): Promise<void> {
        const title = `${job.name} (${job.id})`;
        const texts = { failed: `${title} was not added`, unknown: `it is not known whether ${title} was added`, taskId: job.id };
        const extraMs = STEP_MS * countBefore(job);
        await this.call({ ...texts, extraMs }, async (opened) => {
            if (!job.mayExist) return this.insert(opened, job);
            const found = await this.load(opened, job);
            if (!found) return this.insert(opened, job); // does nothing if another process was faster
            if (found.expired) return this.replace(opened, job);
        });
        this.health.good();
    }

    async find(ref: JobRef): Promise<TaskStatus | null> {
        return this.call({ failed: `the status of ${ref.name} (${ref.id}) is not available` }, async (opened) => {
            const found = await this.load(opened, ref);
            return found && !found.expired ? statusOf(found) : null;
        });
    }

    async remove(ref: JobRef, which: 'waiting' | 'ended'): Promise<boolean> {
        const title = `${ref.name} (${ref.id})`;
        let tried = false; // and the answer was lost
        const texts = { failed: `${title} was not removed`, unknown: `it is not known whether ${title} was removed` };
        const removed = await this.call(texts, async (opened) => {
            const found = await this.load(opened, ref);
            if (!found || found.expired) return tried;
            if (found.job.parentKey) return 'step';
            if (found.state === 'started' || isEnd(found.state) !== (which === 'ended')) return false;
            tried = true;
            return this.connection().remove(opened.queues.get(ref.queue)!, storedId(ref), which);
        });
        if (removed === 'step') throw new Error(`[queue] ${title} ${STEP_OF_MORE}`);
        if (removed) this.health.good();
        return removed;
    }

    async counts(queue: string): Promise<QueueCounts> {
        return this.call({ failed: 'the tasks cannot be counted' }, async ({ queues }) => {
            const counts = await queues.get(queue)!.getJobCounts('waiting', 'prioritized', 'active', 'delayed', 'failed');
            const { waiting = 0, prioritized = 0, active = 0, delayed = 0, failed = 0 } = counts;
            return { waiting: waiting + prioritized, active, delayed, failed };
        });
    }

    async queues(): Promise<Queue[]> {
        const all = await this.call({ failed: 'the queues are not available' }, async ({ queues }) => [...queues.values()]);
        this.handedOut = true;
        return all;
    }

    work(queues: string[], run: (job: ActiveJob) => Promise<Verdict>): Working {
        const { settings, health, log } = this;
        const names = new Map(queues.map((name) => [name, this.fullName(name)]));
        const removeExpired = (queue: string) => this.removeExpired(queue);
        const ended = () => void this.shifts--;
        this.shifts++;
        void this.open();
        return new BullWorking({ names, link: this.connection(), opened: this.whenOpened, settings, health, log, run, removeExpired, ended });
    }

    stopped(): void {} // the tasks wait in the broker

    /** At any other time nobody would notice whether there is a connection. */
    private needed(): boolean {
        return this.shifts > 0 || this.calls > 0;
    }

    private connection(): Link {
        const { broker, health, log } = this;
        const lasting = () => this.opened !== undefined && (this.needed() || this.handedOut);
        return (this.link ??= broker.kind === 'redis' ? new RedisLink(broker, health, log, lasting) : new PostgresLink(broker, health));
    }

    /** Try to reach the broker for the first time, for as long as somebody needs it. After that the link keeps the connection. */
    private async open(): Promise<void> {
        if (this.opened || this.opening) return;
        this.opening = true;
        for (let pauses = 1; !this.opened && this.needed(); pauses = Math.min(2 * pauses, MOST_PAUSES)) {
            try {
                this.opened = await this.tryToOpen();
                this.health.good();
                this.sayOpened(this.opened);
            } catch (error) {
                this.health.bad(toError(error));
                // Rarer and rarer, because the address can be wrong. But whoever waits for an answer does so only for a few seconds.
                for (let n = 0; n === 0 || (n < pauses && this.shifts > 0 && this.calls === 0); n++) {
                    await new Promise((resolve) => setTimeout(resolve, TIMING.recordAgainMs).unref());
                }
            }
        }
        this.opening = false;
    }

    /** BullMQ objects that were made without a connection never recover, so they are made after one and thrown away if it fails. */
    private async tryToOpen(): Promise<Opened> {
        const link = this.connection();
        const { FlowProducer, Queue } = loadBullMQ();
        await link.prepare();
        const flows = new FlowProducer(link.adding, link.backend) as FlowProducer;
        const queues = new Map([...this.settings.queues.keys()].map((name) => [name, new Queue(this.fullName(name), link.adding, link.backend) as Queue]));
        const all: (EventEmitter & Pick<Queue, 'waitUntilReady'>)[] = [flows, ...queues.values()];
        for (const one of all) one.on('error', () => undefined); // the link has reported it
        await Promise.all(all.map((one) => one.waitUntilReady()));
        return { flows, queues };
    }

    private async call<T>(texts: Call, attempt: (opened: Opened) => Promise<T>): Promise<T> {
        this.calls++;
        try {
            return await this.repeat(texts, attempt);
        } finally {
            this.calls--;
        }
    }

    /** Make a call, and repeat it while the broker is away, for `TIMING.callMs` in all. */
    private async repeat<T>({ failed, unknown = failed, taskId, extraMs = 0 }: Call, attempt: (opened: Opened) => Promise<T>): Promise<T> {
        const link = this.connection();
        const start = performance.now();
        let limitMs: number = TIMING.callMs;
        const left = () => start + limitMs - performance.now();
        let mayHaveWorked = false;
        let last: { reason: string; cause: Error } | undefined;
        while (left() > 0) {
            void this.open();
            if (this.opened && (await within(left(), link.usable()))) {
                limitMs = TIMING.callMs + extraMs;
                try {
                    const answer = await within(left(), attempt(this.opened).then((value) => ({ value })));
                    if (answer) return answer.value;
                    throw NO_ANSWER;
                } catch (thrown) {
                    const failure = thrown === NO_ANSWER ? 'lost' : link.failureOf(thrown);
                    const cause = toError(thrown);
                    last = { reason: failure === 'lost' ? 'has not answered' : 'has refused', cause };
                    mayHaveWorked ||= failure === 'lost';
                    if (failure === 'refused') break;
                    this.health.bad(cause);
                    link.renew();
                }
            }
            await pause(AGAIN_MS);
        }
        const { problem } = this.health;
        const { reason, cause } = last ?? { reason: 'cannot be reached', cause: problem };
        const message = `${mayHaveWorked ? unknown : failed}: ${this.label} ${reason}${cause ? ` (${messageOf(cause)})` : ''}`;
        // Before version 6.1 `ioredis` attaches the command with the password to an error, and somebody will log it.
        if (cause) delete (cause as { command?: unknown }).command;
        throw new BrokerError(message, { cause }, taskId, mayHaveWorked);
    }

    private async load({ queues }: Opened, ref: JobRef): Promise<Found | undefined> {
        const queue = queues.get(ref.queue)!;
        // The state first: a job that is read after its end has its result.
        const stored = await queue.getJobState(storedId(ref));
        const job = stored === 'unknown' ? undefined : await queue.getJob(storedId(ref));
        if (!job) return undefined;
        const state = stateOf(stored, job);
        return { job, stored, state, expired: hasExpired(state, job.finishedOn, this.settings.keep) };
    }

    private async insert({ flows }: Opened, job: NewJob): Promise<void> {
        await flows.add(this.toFlow(job));
    }

    /** Only one process may do that, or it would remove what another one has just added. */
    private replace(opened: Opened, job: NewJob): Promise<void> {
        const link = this.connection();
        return link.exclusively(`${this.fullName(job.queue)}:${storedId(job)}`, async () => {
            const start = performance.now();
            for (;;) {
                const found = await this.load(opened, job);
                if (found && !found.expired) return;
                if (!found || (await link.remove(opened.queues.get(job.queue)!, storedId(job), 'ended'))) break;
                // Somebody else is just removing it. As long as it is there, BullMQ leaves out the new task without an error.
                if (performance.now() - start > TIMING.callMs / 2) throw new Error('its old record cannot be removed');
                await pause(AGAIN_MS);
            }
            await this.insert(opened, job);
        });
    }

    /** Never rejects. */
    private async removeExpired(queue: string): Promise<void> {
        const link = this.connection();
        const { completedMs, failedMs } = this.settings.keep;
        try {
            await this.call({ failed: `old records of queue "${queue}" were not removed`, extraMs: TIMING.sweepMs }, async ({ queues }) => {
                await link.removeOld(queues.get(queue)!, 'completed', Date.now() - completedMs);
                await link.removeOld(queues.get(queue)!, 'failed', Date.now() - failedMs);
            });
        } catch (thrown) {
            const { message, cause } = toError(thrown); // that the broker is away has been reported
            if (cause && link.failureOf(cause) === 'refused') this.log.sometimes('Warn', `old records of ${queue}`, HOUR, message);
        }
    }

    private toFlow(job: NewJob, next?: NewJob): FlowJob {
        const marks: Marks = { ...(job.data === null && { noData: true }), steps: job.before.length };
        return {
            name: job.name,
            queueName: this.fullName(job.queue),
            data: job.data,
            opts: {
                jobId: storedId(job),
                ...{ kusto: marks },
                ...(job.delayMs > 0 && { delay: job.delayMs }),
                ...(next && (next.gathers ? { ignoreDependencyOnFailure: true } : { failParentOnFailure: true })),
            },
            children: job.before.map((step) => this.toFlow(step, job)),
        };
    }

    private fullName(queue: string): string {
        const { namespace } = this.settings;
        return namespace ? `${namespace}.${queue}` : queue;
    }
}

const countBefore = ({ before }: NewJob): number => before.reduce((sum, step) => sum + 1 + countBefore(step), 0);

const STATES: Record<string, TaskState | undefined> = { completed: 'success', failed: 'failure', active: 'started' };

const stateOf = (stored: string, { attemptsMade }: Job): TaskState => STATES[stored] ?? (attemptsMade > 0 ? 'retry' : 'pending');

async function statusOf({ job, stored, state }: Found): Promise<TaskStatus> {
    const reason = state === 'success' ? undefined : job.failedReason;
    const neverRan = reason?.startsWith(NOT_RUN);
    // BullMQ counts it as an attempt when it writes such a reason.
    const notAnAttempt = neverRan || reason === DIED;
    return {
        state,
        attempts: job.attemptsMade + (state === 'started' ? 1 : 0) - (notAnAttempt ? 1 : 0),
        progress: stored === 'waiting-children' || job.name === GROUP ? await stepsBefore(job) : job.progress,
        result: state === 'success' ? job.returnvalue : null,
        error: (neverRan ? reason!.slice(NOT_RUN.length) : reason) ?? null,
        enqueuedAt: new Date(job.timestamp),
        startedAt: job.processedOn && !neverRan ? new Date(job.processedOn) : null,
        finishedAt: isEnd(state) ? new Date(job.finishedOn!) : null,
    };
}

async function stepsBefore(job: Job): Promise<{ done: number; failed: number; total: number }> {
    const { processed = 0, unprocessed = 0, ignored = 0, failed = 0 } = await job.getDependenciesCount();
    return { done: processed, failed: ignored + failed, total: processed + unprocessed + ignored + failed };
}
