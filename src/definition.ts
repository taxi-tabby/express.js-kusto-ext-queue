import { checkDriver } from './brokers/drivers';
import { QueueTask } from './defineTask';
import { DAY, HOUR, readDuration } from './duration';
import { briefly } from './thrown';
import type { QueueOptions, TaskContext } from './types';

/** Longer waits need more than one `setTimeout`, which can hold about 24.8 days. */
const MAX_TIMEOUT_MS = 24 * DAY;

/** A slash would end the name inside the id under which a task is stored. */
const TASK_NAME = /^[\w.-]+$/;
const QUEUE_NAME = /^[a-z0-9_-]+$/;

/** A validated task. */
export interface TaskSettings {
    readonly name: string;
    readonly queue: string;
    readonly run: (data: unknown, context: TaskContext) => unknown;
    readonly retries: number;
    readonly retryDelayMs: number;
    readonly timeoutMs: number | undefined;
    readonly once: boolean;
}

export interface QueueConfig {
    readonly concurrency: number;
    readonly rateLimit: { readonly max: number; readonly perMs: number } | undefined;
}

/** Everything but the broker and the worker: those depend on where it runs, and are read when it starts. */
export interface Settings {
    readonly tasks: ReadonlyMap<string, TaskSettings>;
    readonly queues: ReadonlyMap<string, QueueConfig>;
    readonly keep: { readonly completedMs: number; readonly failedMs: number };
    readonly namespace: string;
}

export interface BrokerSettings {
    readonly kind: 'memory' | 'redis' | 'postgres';
    readonly url: string;
    /** For the log, without user, password and options. */
    readonly label: string;
}

export interface Environment {
    readonly broker: BrokerSettings;
    /** The queues to work on. */
    readonly workOn: string[];
    readonly warning: string | undefined;
}

/** Values from user code, which may not have been type-checked (`.js`, `transpileOnly`). */
type Raw = Record<string, unknown>;

/** Collects what is wrong, to report all of it in one error. */
class Problems {
    private readonly found: string[] = [];

    check<T>(where: string, read: () => T): T | undefined {
        try {
            return read();
        } catch (error) {
            this.found.push(where + (error as Error).message);
            return undefined;
        }
    }

    throwIfAny(): void {
        if (this.found.length === 0) return;
        throw new Error(`[queue] invalid configuration:\n${this.found.map((problem) => `  - ${problem}`).join('\n')}`);
    }
}

export function resolveOptions(options: QueueOptions): Settings {
    const problems = new Problems();
    const check = problems.check.bind(problems);
    const raw: Raw = { ...options };

    const namespace = check('', () => readNamespace(raw.namespace)) ?? '';
    const kept = Object(raw.keep) as Raw;
    const keep = {
        completedMs: check('', () => readDuration('keep.completed', kept.completed ?? '1h', '1h')) ?? 0,
        failedMs: check('', () => readDuration('keep.failed', kept.failed ?? '7d', '7d')) ?? 0,
    };

    const queues = new Map<string, QueueConfig>([['default', { concurrency: 5, rateLimit: undefined }]]);
    for (const [name, value] of Object.entries(check('', () => readObject('queues', raw.queues)) ?? {})) {
        const at = `queue "${name}": `;
        check(at, () => checkQueueName(name));
        const queue = check(at, () => readQueue(value));
        queues.set(name, {
            concurrency: (queue && check(at, () => readCount('concurrency', queue.concurrency ?? 5, 1))) ?? 0,
            rateLimit: queue?.rateLimit === undefined ? undefined : readRateLimit(at, Object(queue.rateLimit) as Raw, check),
        });
    }

    const tasks = new Map<string, TaskSettings>();
    (check('', () => readList(raw.tasks)) ?? []).forEach((item, index) => {
        const name = check(`tasks[${index}]: `, () => readName(item, tasks));
        if (name === undefined) return; // nothing to report the rest under
        const task = (item as QueueTask).options as unknown as Raw;
        const at = `task "${name}": `;
        const once = check(at, () => readFlag('once', task.once)) ?? false;
        const retries = check(at, () => readRetries(task, once)) ?? 0;
        tasks.set(name, {
            name,
            run: check(at, () => readRun(task))!,
            queue: check(at, () => readQueueName(task.queue ?? 'default', queues))!,
            once,
            retries,
            retryDelayMs: check(at, () => readDuration('retryDelay', task.retryDelay ?? '5s', '5s')) ?? 0,
            timeoutMs: task.timeout === undefined ? undefined : check(at, () => readTimeout(task.timeout)),
        });
    });

    problems.throwIfAny();
    return { tasks, queues, keep, namespace };
}

/** Read what differs between the places it runs in, usually from environment variables. */
export function resolveEnvironment(options: Pick<QueueOptions, 'broker' | 'worker'>, { queues }: Settings): Environment {
    const problems = new Problems();
    const wanted = typeof options.broker === 'string' ? options.broker.trim() : options.broker;
    const missing = wanted === undefined || wanted === '';
    const broker = problems.check('', () => (missing ? missingBroker() : readBroker(wanted)));
    if (broker) problems.check('', () => checkDriver(broker.kind));
    const workOn = problems.check('worker', () => readWorker(options.worker, queues, broker));
    problems.throwIfAny();
    return {
        broker: broker!,
        workOn: workOn!,
        warning: missing
            ? "broker is not set, so tasks are only held in memory: they are lost when the process ends (write 'memory' if that is meant)"
            : undefined,
    };
}

function readList(tasks: unknown): unknown[] {
    if (!Array.isArray(tasks)) throw new Error(`tasks must be an array of defineTask() results, got ${briefly(tasks)}`);
    return tasks;
}

function readName(item: unknown, taken: Map<string, unknown>): string {
    if (!(item instanceof QueueTask)) {
        const hint = item === undefined ? ' (a wrong or circular import?)' : '';
        throw new Error(`must be a defineTask() result, got ${briefly(item)}${hint}`);
    }
    const name: unknown = (item.options as unknown as Raw | undefined)?.name;
    if (typeof name !== 'string' || !TASK_NAME.test(name)) {
        throw new Error(`name must consist of a-z, A-Z, 0-9 and _ . -, got ${briefly(name)}`);
    }
    if (taken.has(name)) throw new Error(`the name "${name}" is used more than once`);
    return name;
}

function readRun(task: Raw): TaskSettings['run'] {
    if (typeof task.run !== 'function') throw new Error(`run must be a function, got ${briefly(task.run)}`);
    return (data, context) => (task as { run: TaskSettings['run'] }).run(data, context); // as a method: it may use `this`
}

function readRetries(task: Raw, once: boolean): number {
    const retries = readCount('retries', task.retries ?? 0, 0);
    if (once && retries > 0) throw new Error(`once means it never runs again, so retries must be 0, got ${retries}`);
    if (retries === 0 && task.retryDelay !== undefined) throw new Error('retryDelay has no effect without retries');
    return retries;
}

function readTimeout(timeout: unknown): number {
    const ms = readDuration('timeout', timeout, '30s');
    if (ms > MAX_TIMEOUT_MS) throw new Error(`timeout can be at most 24 days, got ${briefly(timeout)}`);
    return ms;
}

function readFlag(key: string, value: unknown): boolean | undefined {
    if (value === undefined || typeof value === 'boolean') return value;
    throw new Error(`${key} must be true or false, got ${briefly(value)}`);
}

function readCount(key: string, value: unknown, least: number): number {
    if (Number.isInteger(value) && (value as number) >= least) return value as number;
    throw new Error(`${key} must be a whole number from ${least}, got ${briefly(value)}`);
}

function readObject(key: string, value: unknown): Raw | undefined {
    if (value === undefined || (typeof value === 'object' && value !== null && !Array.isArray(value))) return value as Raw;
    throw new Error(`${key} must be an object such as { heavy: { concurrency: 1 } }, got ${briefly(value)}`);
}

function checkQueueName(name: string): void {
    if (name === 'off') throw new Error("the name is taken, worker: 'off' means no queue");
    if (!QUEUE_NAME.test(name)) throw new Error('the name must consist of a-z, 0-9, _ and -');
}

function readQueue(value: unknown): Raw {
    if (typeof value === 'object' && value !== null) return value as Raw;
    throw new Error(`must be an object, got ${briefly(value)}`);
}

function readRateLimit(at: string, { max, per }: Raw, check: Problems['check']): QueueConfig['rateLimit'] {
    return {
        max: check(at, () => readCount('rateLimit.max', max, 1)) ?? 0,
        perMs: check(at, () => readDuration('rateLimit.per', per, '1m')) ?? 0,
    };
}

function readQueueName(name: unknown, queues: ReadonlyMap<string, unknown>): string {
    if (typeof name === 'string' && queues.has(name)) return name;
    throw new Error(`there is no queue "${String(name)}", only: ${[...queues.keys()].join(', ')}`);
}

function readNamespace(namespace: unknown): string {
    if (namespace === undefined || namespace === '') return '';
    if (typeof namespace === 'string' && QUEUE_NAME.test(namespace)) return namespace;
    throw new Error(`namespace must consist of a-z, 0-9, _ and -, got ${briefly(namespace)}`);
}

function missingBroker(): BrokerSettings {
    if (process.env.NODE_ENV === 'production') {
        throw new Error(
            "broker is not set, which NODE_ENV=production does not allow: tasks in memory are lost at every restart (write 'memory' if that is meant)",
        );
    }
    return { kind: 'memory', url: '', label: 'memory' };
}

/** Its errors never repeat the address, which may hold a password. */
function readBroker(address: unknown): BrokerSettings {
    const expected = "broker must be 'memory' or an address such as redis://localhost:6379 or postgres://user:password@localhost:5432/app";
    if (typeof address !== 'string') throw new Error(`${expected}, got ${briefly(address)}`);
    if (address === 'memory') return { kind: 'memory', url: '', label: 'memory' };
    let url: URL;
    try {
        url = new URL(address);
    } catch {
        throw new Error(`${expected}, got something else (is a character of the password not encoded?)`);
    }
    const kind = /^rediss?:$/.test(url.protocol) ? 'redis' : /^postgres(ql)?:$/.test(url.protocol) ? 'postgres' : undefined;
    if (!kind || !url.host) throw new Error(`${expected}, got ${address.includes('://') ? `a ${url.protocol} address` : 'something else'}`);
    if (url.searchParams.get('pgbouncer') === 'true') {
        throw new Error('broker goes through PgBouncer (pgbouncer=true), which cannot pass on notifications; use the direct address of the database');
    }
    return { kind, url: address, label: `${url.protocol}//${url.host}${url.pathname}` };
}

function readWorker(worker: unknown, queues: ReadonlyMap<string, unknown>, broker: BrokerSettings | undefined): string[] {
    const wanted = typeof worker === 'string' ? worker.trim() : worker;
    if (wanted === undefined || wanted === '') return [...queues.keys()];
    if (broker?.kind === 'memory') throw new Error(' must be left out with the memory broker: no other process can see its tasks');
    if (typeof wanted !== 'string') throw new Error(`: must be text such as 'default,heavy', got ${briefly(wanted)}`);
    if (wanted === 'off') return [];
    const names = wanted.split(',').map((name) => name.trim());
    for (const name of names) {
        if (!queues.has(name)) {
            const known = [...queues.keys()].join(', ');
            throw new Error(`: there is no queue "${name}", only: ${known} (leave it out for all of them, 'off' for none)`);
        }
    }
    return [...new Set(names)];
}
