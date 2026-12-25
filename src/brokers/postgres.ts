import type { Queue } from 'bullmq';
import type { Client, ClientConfig, Pool, PoolClient, QueryConfig } from 'pg';
import type { BrokerSettings } from '../definition';
import { TIMING } from '../timing';
import { loadBullMQ, loadPg } from './drivers';
import { isAnswer, REMOVED_AT_ONCE } from './link';
import type { Failure, Health, Link } from './link';

/** BullMQ always uses this one if it is given a pool. */
const SCHEMA = 'bullmq';

/** Errors of the server that pass: connection, conflict, resources, shutdown or start, system, and read-only during a failover. */
const TEMPORARY = /^(08|40|53|57|58)|^25006$/;
const NO_PERMISSION = '42501';

/** Connections for adding and asking, and for what the workers record. */
const SHARED = 4;

/** Like BullMQ itself when a task ends. Its `clean()` would also remove the results that a step still waits for. */
const REMOVE_OLD = `
    WITH old AS (
        SELECT id FROM job WHERE queue = $1 AND state = $2 AND finished_at_ms <= $3
        ORDER BY finished_at_ms LIMIT ${REMOVED_AT_ONCE} FOR UPDATE SKIP LOCKED
    )
    DELETE FROM job USING old WHERE job.queue = $1 AND job.id = old.id`;

/**
 * With all that has to end before it, and only if it is in one of the states when that happens. BullMQ looks for locks
 * too, but not behind a step that has ended: a chord fails while others in it are still running, or have not even begun.
 * A row that somebody else holds belongs to a task that is just being started, recorded or removed. So this never waits
 * while it holds others.
 */
const REMOVE = `
    WITH RECURSIVE wanted AS (
        SELECT queue, id FROM job WHERE queue = $1 AND id = $2
        UNION ALL
        SELECT job.queue, job.id FROM wanted JOIN job ON job.parent_queue = wanted.queue AND job.parent_id = wanted.id
    ), held AS MATERIALIZED (
        SELECT job.queue, job.id, job.state IN ('completed', 'failed') AS ended,
            job.locked_until_ms > extract(epoch FROM clock_timestamp()) * 1000 AS running
        FROM job JOIN wanted USING (queue, id) FOR UPDATE OF job SKIP LOCKED
    )
    SELECT remove($1, $2, true) AS removed
    WHERE (SELECT count(*) FROM held) = (SELECT count(*) FROM wanted)
    AND (SELECT ended FROM held WHERE queue = $1 AND id = $2) = $3
    AND NOT EXISTS (SELECT FROM held WHERE running OR ($3 AND NOT ended))`;

/** One pool for everything, because connections to PostgreSQL are expensive. */
export class PostgresLink implements Link {
    readonly backend = loadBullMQ().createPostgresBackend;
    readonly adding: { connection: Pool };
    private readonly connection: ClientConfig;
    private readonly pool: Pool;
    private replacing: Promise<unknown> = Promise.resolve();

    constructor(
        { url }: BrokerSettings,
        private readonly health: Health,
    ) {
        this.connection = {
            connectionString: withSearchPath(url),
            connectionTimeoutMillis: TIMING.callMs,
            keepAlive: true,
            keepAliveInitialDelayMillis: 10_000,
        };
        const { Pool } = loadPg();
        this.pool = new Pool({ ...this.connection, max: SHARED, idleTimeoutMillis: TIMING.idleMs, allowExitOnIdle: true });
        // Of a connection that was idle. `pg` attaches the connection with its password, and somebody will log it.
        this.pool.on('error', (error) => {
            delete (error as { client?: unknown }).client;
            health.bad(error);
        });
        this.pool.on('connect', (client) => {
            // While somebody holds it, the pool does not listen, and an error that nobody listens for ends the process.
            client.on('error', () => undefined);
            health.connected();
        });
        this.adding = { connection: forBullMQ(this.pool, health) };
    }

    /** Each worker keeps one connection to be notified, and gives it back when it is closed. */
    openWorking(queues: number) {
        const { options } = this.pool;
        options.max += queues;
        return { options: this.adding, close: () => void (options.max -= queues) };
    }

    /** With a connection of its own, because a new version of BullMQ may have a lot to change: that can take longer than any other call. */
    async prepare(): Promise<void> {
        const { Client } = loadPg();
        const client = new Client(this.connection);
        client.on('error', () => undefined); // what is under way is rejected as well
        try {
            await client.connect();
            await createTables(client);
        } finally {
            client.end().catch(() => undefined);
        }
    }

    /** Without a round trip, as long as there is an idle one in the pool. */
    async usable(): Promise<boolean> {
        try {
            (await this.pool.connect()).release();
            return true;
        } catch (error) {
            this.health.bad(error as Error);
            return false;
        }
    }

    failureOf(error: unknown): Failure {
        return classify(error);
    }

    /** A pool drops every connection that does not answer. */
    renew(): void {}

    exclusively<T>(name: string, work: () => Promise<T>): Promise<T> {
        // One at a time in this process: each holds a connection while its work needs others.
        const turn = this.replacing.then(() => this.locked(name, work));
        this.replacing = turn.catch(() => undefined);
        return turn;
    }

    async remove(queue: Queue, id: string, which: 'waiting' | 'ended'): Promise<boolean> {
        const { rows } = await this.pool.query<{ removed: number }>(limited(REMOVE, [queue.name, id, which === 'ended']));
        return rows.length > 0 && rows[0].removed > 0; // it removes nothing of which a part is running
    }

    async removeOld(queue: Queue, ended: 'completed' | 'failed', before: number): Promise<void> {
        const query = limited(REMOVE_OLD, [queue.name, ended, before]);
        while ((await this.pool.query(query)).rowCount === REMOVED_AT_ONCE);
    }

    private async locked<T>(name: string, work: () => Promise<T>): Promise<T> {
        let client: PoolClient | undefined;
        try {
            client = await this.pool.connect();
            await client.query(limited('BEGIN'));
            await client.query(limited('SELECT pg_advisory_xact_lock(hashtextextended($1, 0))', [name]));
            const result = await work();
            await client.query(limited('COMMIT'));
            client.release();
            return result;
        } catch (error) {
            client?.release(true); // ends the connection, and with it the lock
            throw error;
        }
    }
}

async function createTables(client: Client): Promise<void> {
    try {
        await loadBullMQ().runMigrations(client, SCHEMA);
    } catch (error) {
        // Not allowed to create anything. That is fine if somebody else has done it.
        if ((error as { code?: string }).code !== NO_PERMISSION) throw error;
        const { rows } = await client.query<{ found: boolean }>('SELECT to_regclass($1) IS NOT NULL AS found', [`${SCHEMA}.migration`]);
        if (rows[0].found) return;
        throw new Error(`there is no schema "${SCHEMA}" yet, and this user is not allowed to create it`, { cause: error });
    }
}

/** The pool as BullMQ sees it. */
function forBullMQ(pool: Pool, health: Health): Pool {
    const { ConnectionClosedError } = loadBullMQ();
    /*
     * BullMQ repeats what it could not record only for its own kind of error. Any other, such as those of
     * `pg` for a lost connection, it takes for a failure of the task: one that has ended would be marked as
     * failed, or run again.
     */
    const query = async (text: string, values: unknown[] = []) => {
        try {
            return await pool.query(limited(text, values, patienceFor(values)));
        } catch (thrown) {
            const error = thrown as Error;
            if (isAnswer(error) && classify(error) === 'refused') throw error;
            health.bad(error);
            throw new ConnectionClosedError(error.message, error);
        }
    };
    // Each of its objects would listen for errors, and go on after it was closed. The link does that for all of them.
    const on = () => undefined;
    const own = new Map<string | symbol, unknown>([
        ['query', query],
        ['on', on],
    ]);
    return new Proxy(pool, {
        get(target, key) {
            const value = own.get(key) ?? Reflect.get(target, key);
            return typeof value === 'function' ? value.bind(target) : value;
        },
    });
}

/** A statement whose answer is not waited for without end. The types of `pg` do not know that. */
const limited = (text: string, values: unknown[] = [], query_timeout = TIMING.silenceMs) => ({ text, values, query_timeout }) as QueryConfig;

/** The longer the values, the longer an answer may take: a single statement adds a whole group. 10,000 steps are about 4 MB. */
function patienceFor(values: unknown[]): number {
    const length = values.reduce<number>((sum, value) => sum + (typeof value === 'string' ? value.length : 0), 0);
    return TIMING.silenceMs + length / 50;
}

function classify(thrown: unknown): Failure {
    const { ConnectionClosedError } = loadBullMQ();
    const wrapped = thrown instanceof ConnectionClosedError;
    const error = (wrapped && thrown.cause) || thrown;
    // The server has answered, so the statement has not been carried out.
    if (isAnswer(error)) return TEMPORARY.test(error.code ?? '') ? 'not sent' : 'refused';
    const { syscall, message } = error as NodeJS.ErrnoException;
    if (syscall === 'connect' || syscall === 'getaddrinfo' || /trying to connect|connection timeout/.test(message)) return 'not sent';
    return wrapped || syscall !== undefined || /^Connection terminated|not queryable|read timeout/.test(message) ? 'lost' : 'refused';
}

/** Options in the address win over those of the pool, so this has to be there too. */
function withSearchPath(address: string): string {
    const url = new URL(address);
    const options = [url.searchParams.get('options'), `-c search_path=${SCHEMA}`].filter(Boolean);
    url.searchParams.set('options', options.join(' '));
    return url.href;
}
