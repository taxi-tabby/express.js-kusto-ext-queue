import { DAY, HOUR, SECOND } from './duration';

const MINUTE = 60 * SECOND;

/** Times that are not options. The tests shorten some of them. */
export const TIMING = {
    /** What one call to the broker may take in all, so that no request hangs. */
    callMs: 5 * SECOND,
    /** A connection on which an answer takes longer than this is dropped. Workers wait up to 10 seconds for a task. */
    silenceMs: 15 * SECOND,
    /** How long a connection to PostgreSQL is kept that nobody needs. */
    idleMs: 10 * SECOND,
    /** How long a worker that no longer answers keeps its tasks, and how often the others look for such tasks. */
    lockMs: 30 * SECOND,
    stalledCheckMs: 15 * SECOND,
    /** How often to try again while the broker is away: to record what has ended, and to connect, but that becomes rarer. */
    recordAgainMs: SECOND,
    /** How often records that have expired are removed. */
    sweepMs: MINUTE,
    /** How long a function may take to react to its `signal`: at the end of `timeout`, and when the server stops. */
    timeoutGraceMs: 5 * SECOND,
    stopGraceMs: SECOND,
    /** How long `stop()` waits for the broker after that. */
    closeMs: 2 * SECOND,
    /** The first warning about a task that has no `timeout`. The next ones come at twice the time each. */
    longRunMs: 15 * MINUTE,
    /** How long a task waits for a version that knows it: at first, at most at a time, and in all. */
    unknownFirstMs: 10 * SECOND,
    unknownMostMs: 10 * MINUTE,
    unknownInAllMs: DAY,
    /** The longest wait to which the delay of a retry doubles. */
    retryMostMs: HOUR,
    /** How often `get()` asks: at first, and later. */
    askFirstMs: 50,
    askMostMs: 500,
};
