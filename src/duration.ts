import { briefly } from './thrown';

export const SECOND = 1000;
export const HOUR = 3_600_000;
export const DAY = 24 * HOUR;

const PATTERN = /^(\d+(?:\.\d+)?)(ms|s|m|h|d)$/;
const UNIT_MS: Record<string, number> = { ms: 1, s: SECOND, m: 60 * SECOND, h: HOUR, d: DAY };

/** Beyond that it is a mistake in a calculation, and Redis loses precision. */
const MAX_DELAY_MS = 3653 * DAY;

/** For how long a task is to wait. */
export function checkDelay(what: string, ms: number): number {
    if (ms <= MAX_DELAY_MS) return ms;
    throw new Error(`${what} can be at most 10 years`);
}

/** Milliseconds from an option, at least `least`. The `example` is for the error. */
export function readDuration(key: string, value: unknown, example: string, least = 1): number {
    if (typeof value === 'number' && value > 0 && value < SECOND) {
        throw new Error(`${key} ${value} would be milliseconds; write '${value}s' or '${value}ms'`);
    }
    const match = typeof value === 'string' ? PATTERN.exec(value) : null;
    const ms = Math.round(match ? Number(match[1]) * UNIT_MS[match[2]] : typeof value === 'number' ? value : NaN);
    if (Number.isFinite(ms) && ms >= least) return ms;
    throw new Error(`${key} must be a duration such as '${example}', or milliseconds, got ${briefly(value)}`);
}
