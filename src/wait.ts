/** 24.8 days. A timer that is to take longer ends at once. */
export const MAX_TIMER_MS = 2 ** 31 - 1;

export const pause = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

/** The answer, or `undefined` if it takes longer than `ms`. */
export function within<T>(ms: number, answer: Promise<T>): Promise<T | undefined> {
    return new Promise((resolve, reject) => {
        const timer = setTimeout(() => resolve(undefined), Math.min(Math.max(0, ms), MAX_TIMER_MS));
        answer.then(resolve, reject).finally(() => clearTimeout(timer));
    });
}
