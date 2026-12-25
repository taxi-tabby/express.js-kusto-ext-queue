import type { BackendFactory, Queue, QueueBaseOptions } from 'bullmq';
import type { Log } from '../log';
import { messageOf } from '../thrown';

/**
 * What became of a call that failed. `not sent`: it certainly had no effect. `lost`: nobody knows.
 * `refused`: it had no effect, and trying again does not help.
 */
export type Failure = 'not sent' | 'lost' | 'refused';

/** Options that every BullMQ object gets. Their type depends on the broker, like that of the backend. */
type Connection = Pick<QueueBaseOptions<any>, 'connection' | 'skipVersionCheck'>;

/** The connections of one process to a broker. */
export interface Link {
    readonly backend: BackendFactory<any, any>;
    /** For BullMQ objects that add and ask. They must be made after `prepare()`. */
    readonly adding: Connection;
    /** For as many workers as there are `queues`. The one who has asked for it closes it. */
    openWorking(queues: number): { readonly options: Connection; close(): void };
    /** Try once to connect, and to create the tables where there are any. */
    prepare(): Promise<void>;
    /** Whether there is a connection. Without one a call could be sent much later, when nobody expects it any more. */
    usable(): Promise<boolean>;
    failureOf(error: unknown): Failure;
    /** Connect again for adding: there is no answer, or the server no longer accepts anything. */
    renew(): void;
    /** Run something while no other process does the same. */
    exclusively<T>(name: string, work: () => Promise<T>): Promise<T>;
    /**
     * Remove a task and all that has to end before it: as a whole, and only if it still is what it is taken for when
     * that happens. `false` if not, if something of it is running, or if it has ended but something before it has not.
     */
    remove(queue: Queue, id: string, which: 'waiting' | 'ended'): Promise<boolean>;
    /**
     * Remove the records of tasks that ended before a time. The server has to compare it itself: a task that has
     * just been added again has the same id. The results that a step still waits for must stay.
     */
    removeOld(queue: Queue, ended: 'completed' | 'failed', before: number): Promise<void>;
}

/** How many records are removed at a time, so that the server can go on with other things in between. */
export const REMOVED_AT_ONCE = 1000;

/** The server itself has said this: PostgreSQL adds a severity, and `ioredis` has a class for it. */
export function isAnswer(error: unknown): error is Error & { code?: string } {
    const { name, severity } = Object(error) as { name?: unknown; severity?: unknown };
    return severity !== undefined || name === 'ReplyError';
}

/** Tells the operator about the broker: at most twice a minute what is wrong, however often it fails, and then that it works again. */
export class Health {
    /** Why it does not work at the moment, if that is known. */
    problem: Error | undefined;
    private everGood = false;
    private reported = false;

    constructor(
        private readonly label: string,
        private readonly log: Log,
    ) {}

    bad(error: Error): void {
        this.problem = error;
        const message = `${this.label} cannot be reached or does not work, trying again: ${messageOf(error)}`;
        if (this.log.sometimes('Error', 'broker', 30_000, message)) this.reported = true;
    }

    /** There is a new connection. That is not enough for the first time, nor if the server answers but refuses to work. */
    connected(): void {
        if (this.everGood && !isAnswer(this.problem) && !isAnswer(this.problem?.cause)) this.good();
    }

    /** Everything is ready, or something has been stored. */
    good(): void {
        this.problem = undefined;
        if (!this.everGood) this.log.write('Info', `connected to ${this.label}`);
        else if (this.reported) this.log.write('Info', `${this.label} works again`);
        this.everGood = true;
        this.reported = false;
    }
}
