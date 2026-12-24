import { inspect } from 'util';

/** Enough to find the reason. An AggregateError can hold thousands. */
const MAX_CAUSES = 10;

/**
 * Anything can be thrown, even something that throws when it is read. An object that is not an error
 * becomes the cause of one, so that its fields reach the log as fields, where the framework masks
 * secrets, and not inside a message.
 */
export function toError(thrown: unknown): Error {
    try {
        const { name, message, status } = Object(thrown) as Record<string, unknown>;
        // `instanceof` misses errors of another realm, such as those of Node inside Jest.
        if (typeof name === 'string' && typeof message === 'string') return thrown as Error;
        if (typeof thrown === 'string') return new Error(thrown);
        let text = typeof message === 'string' ? message : briefly(thrown);
        // `throw response` after a failed fetch(): its fields are getters, which no logger prints.
        if (typeof status === 'number') text += `, status ${status}`;
        return typeof thrown === 'object' && thrown !== null ? new Error(text, { cause: thrown }) : new Error(text);
    } catch {
        return new Error('something that cannot be read was thrown');
    }
}

/**
 * What is behind an error: its `cause`, the `errors` of an AggregateError, and what is behind those.
 * To be logged next to it, because the framework's logger prints only the enumerable fields of an error.
 * Each one is followed by what is behind it, so that many failures of one kind do not push out the reason.
 */
export function causesOf(error: Error): unknown[] {
    const found = new Set<unknown>();
    const visit = (item: unknown): void => {
        if (item === undefined || item === null || found.has(item) || found.size > MAX_CAUSES) return;
        try {
            const { cause, errors } = Object(item) as { cause?: unknown; errors?: unknown };
            found.add(item);
            for (const next of [cause, ...(Array.isArray(errors) ? errors : [])]) visit(next);
        } catch {
            // What cannot be read cannot be printed either. It would cost the whole line.
        }
    };
    visit(error);
    return [...found].slice(1); // without the error itself
}

/** A value for a message: objects only by the name of their class. */
export function briefly(value: unknown): string {
    return inspect(value, { depth: -1 });
}

/** What an error says. Node leaves the message empty if a host has two addresses and neither of them accepts a connection. */
export function messageOf(error: Error): string {
    return error.message || (error as NodeJS.ErrnoException).code || error.name;
}

/** Enough to understand it. A message can hold the whole page that a server answered with. */
const MAX_TEXT = 2000;

/** The text of an error as every broker can store it: PostgreSQL refuses NUL characters and halves of characters. */
export function storableText(text: string, most = MAX_TEXT): string {
    const short = text.length > most ? `${text.slice(0, most)}…` : text;
    return short.replace(/\0/g, '\\0').replace(/\p{Surrogate}/gu, '\ufffd');
}
