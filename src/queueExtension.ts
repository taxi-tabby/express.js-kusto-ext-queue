import type { Queue } from 'bullmq';
import { App } from './app';
import { QueueTask } from './defineTask';
import { resolveOptions } from './definition';
import { whileListening } from './server';
import type { Duration, KustoExtension, QueueCounts, QueueOptions } from './types';

export interface QueueExtension extends KustoExtension {
    name: string;
    /** Work on the queues without a server, e.g. in a test. With a server this happens when it listens. */
    start(): void;
    /**
     * Take no more tasks and wait for those that are running: up to `grace` (default: `SHUTDOWN_DRAIN_MS`, or 25 seconds).
     * Then their `signal` is aborted, and a second later the rest goes back to the queue, for another process.
     * `true` if all of them have ended by themselves. Tasks can still be added.
     */
    stop(grace?: Duration): Promise<boolean>;
    /** How many tasks there are in each queue. Steps that wait for others are not counted. */
    status(): Promise<Record<string, QueueCounts>>;
    /** The BullMQ queues, for a dashboard such as bull-board. Empty with the memory broker. */
    queues(): Promise<Queue[]>;
}

/**
 * Create the extension: `export default queue({ tasks: [...] })` in `src/app/extensions/queue.ts`.
 * Throws if a task or a queue is not valid. The broker and the worker are checked when the server starts.
 */
export function queue(options: QueueOptions): QueueExtension {
    const app = new App(options, resolveOptions(options));
    for (const task of options.tasks) (task as QueueTask).bind(app);
    return {
        name: '@expressjs-kusto/queue',
        onInit({ app: server, log }) {
            app.log.target = log;
            app.open();
            whileListening(server, app);
        },
        async onShutdown({ graceMs, drained }) {
            await app.stop(graceMs, drained);
        },
        start: () => app.start(),
        stop: (grace) => app.stop(grace),
        status: () => app.status(),
        queues: () => app.queues(),
    };
}
