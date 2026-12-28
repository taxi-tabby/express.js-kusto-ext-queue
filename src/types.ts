import type { Express, Router, RequestHandler } from 'express';

/**
 * Minimal structural mirror of the Express.js-Kusto core extension contract
 * (`@lib/extensions/extensionTypes`). The core validates extensions *structurally*
 * at load time, so this package depends only on these shapes — not on the core
 * package — which keeps it independently buildable and publishable. These must stay
 * structurally compatible with the core's contract.
 */

/** Stable router context an extension router method receives (mirror of core `RouterContext`). */
export interface KustoRouterContext {
    router: Router;
    basePath: string;
    wrapHandler(handler: (...args: any[]) => any, serialize?: any): RequestHandler;
    wrapMiddleware(handler: (...args: any[]) => any): RequestHandler;
    registerDocumentation(method: string, path: string, config: any): void;
    [key: string]: any;
}

/** Minimal logger surface (mirror of the core `log`). */
export interface KustoLog {
    Info(message: string, meta?: any): void;
    Warn(message: string, meta?: any): void;
    Error(message: string, meta?: any): void;
    Debug?(message: string, meta?: any): void;
    [level: string]: any;
}

/** Context for `onInit` (mirror of core `ExtensionInitContext`). */
export interface KustoExtensionInitContext {
    app: Express;
    config: Record<string, any>;
    registerMiddleware(mw: RequestHandler): void;
    log: KustoLog;
}

/** Context for `onShutdown` (mirror of core `ExtensionShutdownContext`, core 0.7.0 and later). */
export interface KustoExtensionShutdownContext {
    graceMs: number;
    drained: Promise<boolean>;
    log: KustoLog;
}

/** Context for `onBuild` (mirror of core `ExtensionBuildContext`). */
export interface KustoExtensionBuildContext {
    rootDir: string;
    appDir: string;
    isProduction: boolean;
    log: KustoLog;
}

/** A Kusto extension object (mirror of core `KustoExtension`). */
export interface KustoExtension {
    name: string;
    version?: string;
    routerMethods?: Record<string, (ctx: KustoRouterContext, ...args: any[]) => void>;
    onInit?(ctx: KustoExtensionInitContext): void | Promise<void>;
    onShutdown?(ctx: KustoExtensionShutdownContext): void | Promise<void>;
    onBuild?(ctx: KustoExtensionBuildContext): void | Promise<void>;
}

/** Milliseconds (at least 1000), or text with a unit: `'500ms'`, `'30s'`, `'10m'`, `'1h'`, `'3d'`. */
export type Duration = number | `${number}${'ms' | 's' | 'm' | 'h' | 'd'}`;

/** What JSON would lose, refuse or turn into something else. */
type NotJson = Date | bigint | symbol | ((...args: any[]) => unknown) | Map<any, any> | Set<any> | RegExp | Uint8Array | Error;
type JsonOnly<T> = unknown extends T
    ? T
    : T extends string | number | boolean | null | undefined | void
      ? T
      : T extends NotJson
        ? never
        : T extends object
          ? { [K in keyof T]: JsonOnly<T[K]> }
          : never;

/** Makes the compiler explain why a task is refused. `any` and `unknown` pass, they are checked at run time. */
type MustBeJson<T, Message extends string> = [T] extends [JsonOnly<T>] ? unknown : { run: Message };

/** The options of a task, refused by the compiler if its data or its result does not survive JSON. */
export type CheckedTaskOptions<D, R> = TaskOptions<D, R> &
    MustBeJson<D, 'The data of a task must be JSON: no Date, bigint, Map, Set, Buffer or function in it'> &
    MustBeJson<R, 'The result of a task must be JSON: no Date, bigint, Map, Set, Buffer or function in it'>;

/** The framework logger, as far as tasks need it. */
export interface TaskLog {
    Debug(message: string, meta?: any): void;
    Info(message: string, meta?: any): void;
    Warn(message: string, meta?: any): void;
    Error(message: string, meta?: any): void;
}

/** What a task's `run` receives next to its data. */
export interface TaskContext {
    readonly id: string;
    /** 1 for the first try, 2 after one failure, … */
    readonly attempt: number;
    /** What the step before it in a `chain` returned. After a `group`: a list, in the order of the group. */
    readonly previous: unknown;
    /** Aborted at the end of `timeout`, and when the server stops and the task has not ended in time. */
    readonly signal: AbortSignal;
    /**
     * Shown by `status()`. Never throws: if it cannot be saved, that is only logged. Waits at most 5 seconds if the
     * broker is away.
     */
    progress(value: unknown): Promise<void>;
    readonly log: TaskLog;
}

export interface TaskOptions<D, R> {
    /** Unique, and the same in every version that is deployed: waiting tasks are found again by it. */
    name: string;
    /** One of `queues`. Default: `'default'`. */
    queue?: string;
    /** How often to try again after a failure. Default: 0. */
    retries?: number;
    /** The wait before the first retry. It doubles each time, up to an hour, and is shortened by up to half at random. Only with `retries`. Default: `'5s'`. */
    retryDelay?: Duration;
    /** For one attempt. Then its `signal` is aborted and the attempt has failed. Default: none. */
    timeout?: Duration;
    /**
     * Never run it again once it has started, not even if the process died in the middle of it.
     * It is then marked as failed, because nobody knows how far it got. Default: `false`.
     */
    once?: boolean;
    /** Unless `once` is set it can run more than once, so it has to be written for that. */
    run(data: D, context: TaskContext): R | Promise<R>;
}

/** `delay()` can be called without data if the task needs none. */
export type DataArgument<D> = undefined extends D ? [data?: D] : [data: D];

export interface ApplyOptions {
    /** Wait this long first. */
    countdown?: Duration;
    /** Wait until this time. One in the past means now. */
    eta?: Date;
    /** With an id a task is added only once, for as long as its record is kept. Up to 200 characters, without line breaks. */
    id?: string;
}

/** A task with its data, or what `chain`, `group` and `chord` have made of several. It can be a step of another one. */
export interface Signature<R = unknown> {
    /** Add all of it or nothing. Rejects within 5 seconds if the broker cannot be reached. Many steps may take longer. */
    delay(): Promise<TaskResult<R>>;
    /** Never set. It keeps a task itself from being taken for a step: that is `task.s(data)`. */
    readonly name?: undefined;
}

export interface Task<D = any, R = unknown> {
    readonly name: string;
    /** Add it to its queue. Rejects within 5 seconds if the broker cannot be reached. */
    delay(...data: DataArgument<D>): Promise<TaskResult<R>>;
    /** The same with options. */
    applyAsync(data: D, options?: ApplyOptions): Promise<TaskResult<R>>;
    /** A step for `chain`, `group` and `chord`. */
    s(...data: DataArgument<D>): Signature<R>;
    /** Find a task by its id again, e.g. in another request. */
    asyncResult(id: string): TaskResult<R>;
}

export type TaskState = 'pending' | 'started' | 'retry' | 'success' | 'failure';

export interface TaskStatus<R = unknown> {
    /** `pending`: waits for its turn, its time or the steps before it. `retry`: failed, and waits for the next try. */
    state: TaskState;
    /** How often it was started, not counting starts that were handed back because a server stopped. */
    attempts: number;
    /** The last `ctx.progress()`, or 0. Of a step that waits for others, and of a `group`: `{ done, failed, total }`. */
    progress: unknown;
    /** `null` until the state is `success`. */
    result: R | null;
    /** Why the last attempt failed. */
    error: string | null;
    enqueuedAt: Date;
    startedAt: Date | null;
    finishedAt: Date | null;
}

export interface TaskResult<R = unknown> {
    readonly id: string;
    /** `null` if there is no such task, or no longer: see `keep`. Rejects with a `BrokerError` if the broker is away, like the others. */
    status(): Promise<TaskStatus<R> | null>;
    /** Wait for the result. Rejects with a `ResultError` if the task failed, does not exist, or has not ended in time. */
    get(options: { timeout: Duration }): Promise<R>;
    /** Remove it before it starts. `false` if it is running, has ended or does not exist. Throws for a single step of a chain or a group. */
    revoke(): Promise<boolean>;
    /** Remove the record of a task that has ended, so that its id can be used again. Throws for a single step of a chain or a group. */
    forget(): Promise<boolean>;
}

export interface QueueSettings {
    /** How many tasks one process works on at a time. Default: 5. */
    concurrency?: number;
    /** At most `max` starts per `per`, by all processes together. */
    rateLimit?: { max: number; per: Duration };
}

export interface QueueOptions {
    /** Every task, imported statically. */
    tasks: Task<any, any>[];
    /** `redis://…`, `postgres://…` or `'memory'`. If it is not set: memory in development, no start in production. */
    broker?: string | undefined;
    /** Which queues this process works on: `'heavy'`, `'default,heavy'`, `'off'` for none. If it is not set: all of them. Not with a memory broker. */
    worker?: string | undefined;
    queues?: Record<string, QueueSettings>;
    /** How long the record of a task is kept after it has ended. Default: an hour, and 7 days for a failure. */
    keep?: { completed?: Duration; failed?: Duration };
    /** Goes in front of every queue name, for services that share a broker. */
    namespace?: string;
}

export interface QueueCounts {
    waiting: number;
    active: number;
    /** Waiting for its time or for the next try. */
    delayed: number;
    /** Failed, and still kept. */
    failed: number;
}
