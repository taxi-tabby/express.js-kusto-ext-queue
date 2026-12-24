import { resolveEnvironment, resolveOptions } from './definition';
import { Log } from './log';
import type { KustoExtension, QueueOptions } from './types';

export interface QueueExtension extends KustoExtension {
    name: string;
}

/**
 * Create the extension: `export default queue({ tasks: [...] })` in `src/app/extensions/queue.ts`.
 * Throws if a task or a queue is not valid. The broker and the worker are checked when the server starts.
 */
export function queue(options: QueueOptions): QueueExtension {
    const settings = resolveOptions(options);
    const log = new Log();
    return {
        name: '@expressjs-kusto/queue',
        onInit(context) {
            log.target = context.log;
            const { warning } = resolveEnvironment(options, settings);
            if (warning) log.write('Warn', warning);
        },
    };
}
