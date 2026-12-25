import { randomUUID } from 'crypto';
import { types } from 'util';
import type { App } from './app';
import { Step } from './canvas';
import { checkDelay, readDuration } from './duration';
import { jsonProblem, textProblem } from './json';
import { Result } from './result';
import { briefly } from './thrown';
import type { ApplyOptions, CheckedTaskOptions, DataArgument, Signature, Task, TaskOptions, TaskResult } from './types';

const MAX_ID_LENGTH = 200;
/** Ids are written in the log, where such characters could pretend to be another line. */
const CONTROL = /[\p{Cc}\p{Zl}\p{Zp}]/u;

/**
 * Define a task: `export default defineTask({ name: 'mail.send', run: async ({ to }: { to: string }) => … })`.
 * It can be used once it is listed in `queue({ tasks: [...] })`.
 */
export function defineTask<D, R>(options: CheckedTaskOptions<D, R>): Task<D, R> {
    return new QueueTask<D, R>(options);
}

export class QueueTask<D = any, R = unknown> implements Task<D, R> {
    private app: App | undefined;

    constructor(readonly options: TaskOptions<D, R>) {}

    get name(): string {
        return this.options.name;
    }

    /** Called by `queue()`, so that whoever adds a task has to import nothing but the task. */
    bind(app: App): void {
        this.app = app;
    }

    delay(...[data]: DataArgument<D>): Promise<TaskResult<R>> {
        return this.applyAsync(data as D);
    }

    async applyAsync(data: D, options: ApplyOptions = {}): Promise<TaskResult<R>> {
        const app = this.boundApp();
        const { id, delayMs } = this.read(() => readApplyOptions(options));
        return app.add<R>({
            queue: app.queueOf(this.name)!,
            name: this.name,
            id: id ?? randomUUID(),
            mayExist: id !== undefined,
            data: this.read(() => readData(data)),
            delayMs,
            before: [],
            gathers: false,
        });
    }

    s(...[data]: DataArgument<D>): Signature<R> {
        return new Step<R>(this, this.read(() => readData(data)));
    }

    asyncResult(id: string): TaskResult<R> {
        return new Result<R>(this.boundApp, this.name, id);
    }

    readonly boundApp = (): App => {
        if (this.app) return this.app;
        const where = 'list it in queue({ tasks: […] }) in src/app/extensions/queue.ts';
        throw new Error(`[queue] the task "${this.name}" is not in use: ${where}`);
    };

    private read<T>(read: () => T): T {
        try {
            return read();
        } catch (error) {
            throw new TypeError(`[queue] ${this.name}: ${(error as Error).message}`);
        }
    }
}

/** A copy of the data, because it is stored later than `delay()` was called. Without data it is `null`. */
function readData(data: unknown): unknown {
    if (data === undefined) return null;
    if (data === null) throw new Error('data is null; leave it out, or use an object');
    const problem = jsonProblem(data, 'data');
    if (problem) throw new Error(problem);
    return JSON.parse(JSON.stringify(data));
}

function readApplyOptions({ countdown, eta, id }: ApplyOptions): { id: string | undefined; delayMs: number } {
    if (countdown !== undefined && eta !== undefined) throw new Error('set `countdown` or `eta`, not both');
    let delayMs = countdown === undefined ? 0 : readDuration('countdown', countdown, '10m', 0);
    if (eta !== undefined) {
        if (!types.isDate(eta) || Number.isNaN(eta.getTime())) throw new Error(`eta must be a valid Date, got ${briefly(eta)}`);
        delayMs = Math.max(0, eta.getTime() - Date.now());
    }
    const problem = id === undefined ? null : idProblem(id);
    if (problem) throw new Error(problem);
    return { id, delayMs: checkDelay(eta === undefined ? 'countdown' : 'the time until eta', delayMs) };
}

/** Why something cannot be the id of a task, or `null`. */
export function idProblem(id: unknown): string | null {
    if (typeof id !== 'string' || id === '' || id.length > MAX_ID_LENGTH) {
        return `id must be text of 1 to ${MAX_ID_LENGTH} characters, got ${briefly(typeof id === 'string' ? id.slice(0, 20) : id)}`;
    }
    const problem = textProblem(id) ?? (CONTROL.test(id) ? 'contains a line break or another control character' : null);
    return problem && `id ${problem}`;
}
