import { checkDelay, readDuration } from './duration';
import { messageOf, toError } from './thrown';
import type { Duration } from './types';

/**
 * Throw it in a task to choose the wait before the next attempt: `throw new Retry({ countdown: '10m' })`.
 * It uses up one of the task's `retries`. Without a `countdown` the usual delay applies.
 */
export class Retry extends Error {
    override readonly name = 'Retry';
    readonly countdownMs: number | undefined;

    constructor({ countdown, message, cause }: { countdown?: Duration; message?: string; cause?: unknown } = {}) {
        const reason = cause === undefined ? 'the task asked to be run again' : messageOf(toError(cause));
        super(message ?? reason, cause === undefined ? undefined : { cause });
        const key = 'Retry: countdown';
        this.countdownMs = countdown === undefined ? undefined : checkDelay(key, readDuration(key, countdown, '10m', 0));
    }
}

/** Throw it in a task that will never succeed: it fails at once, whatever `retries` says. */
export class NoRetry extends Error {
    override readonly name = 'NoRetry';

    constructor(message = 'the task gave up', options?: { cause?: unknown }) {
        super(message, options);
    }
}

/** The broker could not be reached or refused. */
export class BrokerError extends Error {
    override readonly name = 'BrokerError';

    constructor(
        message: string,
        options: { cause?: unknown },
        /** The id of the task that was to be added. */
        readonly taskId?: string,
        /** The task may have been added all the same: the connection was lost before the answer came. */
        readonly maybeAdded = false,
    ) {
        super(`[queue] ${message}`, options);
    }
}

/** `get()` has no result to return. */
export class ResultError extends Error {
    override readonly name = 'ResultError';

    constructor(
        message: string,
        /** `failure`: the task failed. `timeout`: it has not ended yet. `unknown`: there is no such task. */
        readonly reason: 'failure' | 'timeout' | 'unknown',
        readonly taskId: string,
    ) {
        super(`[queue] ${message}`);
    }
}
