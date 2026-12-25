import type { Queue } from 'bullmq';
import type { Settings } from '../definition';
import type { ActiveJob, Verdict } from '../runner';
import type { QueueCounts, TaskState, TaskStatus } from '../types';

/** Where to find a task. The id is the one users see. */
export interface JobRef {
    readonly queue: string;
    readonly name: string;
    readonly id: string;
}

/** A task to be added, together with everything that has to end before it. */
export interface NewJob extends JobRef {
    readonly data: unknown;
    readonly delayMs: number;
    /** The id was chosen by the user, so there may be such a task already. */
    readonly mayExist: boolean;
    /** Their ids end with `.p1`, `.p2`, … for a step before, or `.0`, `.1`, … for one of several. See `slotOf`. */
    readonly before: NewJob[];
    /** Runs even if some of `before` have failed: the end of a group. */
    readonly gathers: boolean;
}

/** Holds the tasks. Nothing connects before the first call. */
export interface Broker {
    /** For the log. */
    readonly label: string;
    /** Connect and keep the connection. Problems are logged, and it goes on trying. */
    connect(): void;
    /** All of it or nothing. Does nothing if there is such a task already, unless its record has expired. */
    add(job: NewJob): Promise<void>;
    /** `null` also for a record that has expired but has not been removed yet. */
    find(ref: JobRef): Promise<TaskStatus | null>;
    /** Remove a task, and what has to end before it, unless something of that is running. */
    remove(ref: JobRef, which: 'waiting' | 'ended'): Promise<boolean>;
    counts(queue: string): Promise<QueueCounts>;
    /** For a dashboard. */
    queues(): Promise<Queue[]>;
    /** Hand out tasks until `halt()`. */
    work(queues: string[], run: (job: ActiveJob) => Promise<Verdict>): Working;
    /** `stop()` is done, so the process may end. */
    stopped(): void;
}

export interface Working {
    /** Hand out no more tasks. One that is on its way can still come, and has to be handed back. */
    halt(): void;
    /** Resolves when nothing is running any more, and everything is recorded. Call `halt()` first. */
    idle(): Promise<void>;
    close(): Promise<void>;
}

/** What is stored: ids are unique within a task. Encoded, because BullMQ refuses some characters and plain numbers. */
export const storedId = ({ name, id }: Pick<JobRef, 'name' | 'id'>): string => `${name}/${encodeURIComponent(id)}`;

/** The way back. What something else has put into the queue has an id of its own. */
export function userId(name: string, stored: string): string {
    if (!stored.startsWith(`${name}/`)) return stored;
    try {
        return decodeURIComponent(stored.slice(name.length + 1));
    } catch {
        return stored;
    }
}

/** Under which name a step hands its result to the one after it: `p`, or its number among several. */
export const slotOf = (idOrKey: string): string => idOrKey.slice(idOrKey.lastIndexOf('.') + 1).replace(/^p\d+$/, 'p');

/** Brokers remove old records only in passing, so they have to be recognized. */
export function hasExpired(state: TaskState, finishedAt: number | null | undefined, keep: Settings['keep']): boolean {
    if (!finishedAt) return false;
    if (state === 'success') return Date.now() - finishedAt > keep.completedMs;
    return state === 'failure' && Date.now() - finishedAt > keep.failedMs;
}

export const isEnd = (state: TaskState): boolean => state === 'success' || state === 'failure';

export const STEP_OF_MORE = 'is a step of a chain or a group, which can only be removed as a whole';

/**
 * The beginning of the reason why a step never ran. The rest is the task that failed first, and why it did.
 * It is stored and then recognized, maybe by another version, so it has to stay as it is.
 */
export const NOT_RUN = 'not run, because a step before it failed: ';
