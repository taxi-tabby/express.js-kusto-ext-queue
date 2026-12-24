export const pause = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));

/** The answer, or `undefined` if it takes longer than `ms`. */
export function within<T>(ms: number, answer: Promise<T>): Promise<T | undefined> {
    return new Promise((resolve, reject) => {
        const timer = setTimeout(() => resolve(undefined), Math.max(0, ms));
        answer.then(resolve, reject).finally(() => clearTimeout(timer));
    });
}
