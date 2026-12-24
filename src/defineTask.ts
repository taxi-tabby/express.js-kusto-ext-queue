import type { ApplyOptions, CheckedTaskOptions, DataArgument, Signature, Task, TaskOptions, TaskResult } from './types';

/**
 * Define a task: `export default defineTask({ name: 'mail.send', run: async ({ to }: { to: string }) => … })`.
 * It can be used once it is listed in `queue({ tasks: [...] })`.
 */
export function defineTask<D, R>(options: CheckedTaskOptions<D, R>): Task<D, R> {
    return new QueueTask<D, R>(options);
}

export class QueueTask<D = any, R = unknown> implements Task<D, R> {
    constructor(readonly options: TaskOptions<D, R>) {}

    get name(): string {
        return this.options.name;
    }

    delay(...[data]: DataArgument<D>): Promise<TaskResult<R>> {
        return this.applyAsync(data as D);
    }

    applyAsync(_data: D, _options: ApplyOptions = {}): Promise<TaskResult<R>> {
        throw new Error('not implemented');
    }

    s(..._data: DataArgument<D>): Signature<R> {
        throw new Error('not implemented');
    }

    asyncResult(_id: string): TaskResult<R> {
        throw new Error('not implemented');
    }
}
