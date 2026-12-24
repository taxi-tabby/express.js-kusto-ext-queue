import type { KustoLog, QueueExtension } from '../../src';

export type LogLine = { level: string; message: string; meta?: any };
export type RecordingLog = KustoLog & { lines: LogLine[]; at(level: string): string[] };

/** A logger that records lines, so tests can check what an operator would see. */
export function recordingLog(): RecordingLog {
    const lines: LogLine[] = [];
    const write = (level: string) => (message: string, meta?: any) => void lines.push({ level, message, meta });
    return {
        lines,
        at: (level) => lines.filter((line) => line.level === level).map((line) => line.message),
        Debug: write('Debug'),
        Info: write('Info'),
        Warn: write('Warn'),
        Error: write('Error'),
    };
}

/** Everything an operator could read, metadata included, as the framework's logger prints it. */
export const printed = (log: RecordingLog): string =>
    JSON.stringify(log.lines, (_key, value) =>
        value instanceof Error ? { ...value, name: value.name, message: value.message, stack: value.stack } : value,
    );

/** Hand the extension a logger the way the core does, without a real app. */
export function init(extension: QueueExtension, log = recordingLog()): RecordingLog {
    void extension.onInit!({ app: { listen: () => undefined } as any, config: {}, registerMiddleware: () => undefined, log });
    return log;
}
