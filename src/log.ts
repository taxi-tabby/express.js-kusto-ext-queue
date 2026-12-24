import { causesOf } from './thrown';
import type { KustoLog } from './types';

type Level = 'Debug' | 'Info' | 'Warn' | 'Error';

/** Used until the framework hands over its logger, e.g. in a script. */
const CONSOLE: KustoLog = {
    Debug: (message, ...meta) => console.debug(message, ...meta),
    Info: (message, ...meta) => console.info(message, ...meta),
    Warn: (message, ...meta) => console.warn(message, ...meta),
    Error: (message, ...meta) => console.error(message, ...meta),
};

export class Log {
    target: KustoLog = CONSOLE;
    private readonly lastWritten = new Map<string, number>();

    write(level: Level, message: string, error?: Error): void {
        const text = `[queue] ${message}`;
        if (!error) return this.target[level]?.(text);
        const causes = causesOf(error);
        this.target[level]?.(text, causes.length > 0 ? { error, causes } : { error });
    }

    /** Writes at most one message per `id` in `everyMs`, for what goes on until somebody repairs it. Returns whether it did. */
    sometimes(level: Level, id: string, everyMs: number, message: string, error?: Error): boolean {
        const now = performance.now();
        const last = this.lastWritten.get(id);
        if (last !== undefined && now - last < everyMs) return false;
        this.lastWritten.set(id, now);
        this.write(level, message, error);
        return true;
    }
}
