import type { App } from './app';
import { readDuration } from './duration';
import { BrokerError, ResultError } from './errors';
import { TIMING } from './timing';
import type { Duration, TaskResult, TaskStatus } from './types';

/** Only its id is visible, so it can be logged and sent as JSON. */
export class Result<R> implements TaskResult<R> {
    readonly id: string;
    readonly #name: string;
    readonly #app: () => App;

    constructor(app: () => App, name: string, id: string) {
        this.id = id;
        this.#name = name;
        this.#app = app;
    }

    async status(): Promise<TaskStatus<R> | null> {
        return this.#app().find<R>(this.#name, this.id);
    }

    async get(options: { timeout: Duration }): Promise<R> {
        if (options?.timeout === undefined) throw new Error("[queue] get() needs a timeout, such as { timeout: '10s' }");
        const timeoutMs = readDuration('timeout', options.timeout, '10s');
        const end = performance.now() + timeoutMs;
        const title = `${this.#name} (${this.id})`;
        for (let pauseMs = TIMING.askFirstMs; ; pauseMs = Math.min(pauseMs * 2, TIMING.askMostMs)) {
            let status: TaskStatus<R> | null | undefined;
            let unreachable: BrokerError | undefined;
            try {
                status = await within(end - performance.now(), this.status());
            } catch (error) {
                if (!(error instanceof BrokerError)) throw error;
                unreachable = error; // it may be back in time
            }
            if (status === null) throw new ResultError(`there is no ${title}, or no longer`, 'unknown', this.id);
            if (status?.state === 'success') return status.result as R;
            if (status?.state === 'failure') throw new ResultError(`${title} failed: ${status.error}`, 'failure', this.id);
            const leftMs = end - performance.now();
            if (leftMs <= 0) throw unreachable ?? new ResultError(`${title} has not ended after ${timeoutMs}ms`, 'timeout', this.id);
            await new Promise((resolve) => setTimeout(resolve, Math.min(pauseMs, leftMs)));
        }
    }

    async revoke(): Promise<boolean> {
        return this.#app().remove(this.#name, this.id, 'waiting');
    }

    async forget(): Promise<boolean> {
        return this.#app().remove(this.#name, this.id, 'ended');
    }
}

/** The answer, or `undefined` if it takes longer than `ms`. */
export function within<T>(ms: number, answer: Promise<T>): Promise<T | undefined> {
    return new Promise((resolve, reject) => {
        const timer = setTimeout(() => resolve(undefined), Math.max(0, ms));
        answer.then(resolve, reject).finally(() => clearTimeout(timer));
    });
}
