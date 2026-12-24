import type { Client, ClientConfig, Pool, PoolClient, PoolConfig, QueryConfig } from 'pg';
import type { BrokerSettings } from '../definition';
import { TIMING } from '../timing';
import { loadBullMQ, loadPg } from './drivers';
import { isAnswer } from './link';
import type { Failure, Health, Link } from './link';

/** BullMQ always uses this one if it is given a pool. */
const SCHEMA = 'bullmq';

/** Errors of the server that pass: connection, conflict, resources, shutdown or start, system, and read-only during a failover. */
const TEMPORARY = /^(08|40|53|57|58)|^25006$/;
const NO_PERMISSION = '42501';

/** Connections for adding and asking, and for what the workers record. */
const SHARED = 4;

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
        this.pool = createPool(health, { ...this.connection, max: SHARED, idleTimeoutMillis: TIMING.idleMs, allowExitOnIdle: true });
        this.pool.setMaxListeners(0); // BullMQ adds one for each of its objects
        this.pool.on('error', (error) => health.bad(error)); // of a connection that was idle
        this.pool.on('connect', () => health.connected());
        this.adding = { connection: this.pool };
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

    private async locked<T>(name: string, work: () => Promise<T>): Promise<T> {
        let client: PoolClient | undefined;
        try {
            client = await this.pool.connect();
            await client.query('BEGIN');
            await client.query('SELECT pg_advisory_xact_lock(hashtextextended($1, 0))', [name]);
            const result = await work();
            await client.query('COMMIT');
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

/**
 * BullMQ repeats what it could not record only for its own kind of error. Any other, such as those of
 * `pg` for a lost connection, it takes for a failure of the task: one that has ended would be marked as
 * failed, or run again.
 */
function createPool(health: Health, config: PoolConfig): Pool {
    const { Pool } = loadPg();
    const { ConnectionClosedError } = loadBullMQ();
    class RepeatingPool extends Pool {
        // Of its overloads BullMQ only uses this one.
        override async query(...[text, values = []]: any[]): Promise<any> {
            try {
                return await super.query({ text, values, query_timeout: patienceFor(values) } as QueryConfig);
            } catch (thrown) {
                const error = thrown as Error;
                if (isAnswer(error) && classify(error) === 'refused') throw error;
                health.bad(error);
                throw new ConnectionClosedError(error.message, error);
            }
        }
    }
    return new RepeatingPool(config);
}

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
