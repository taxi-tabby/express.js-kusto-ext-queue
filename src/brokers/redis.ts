import { randomUUID } from 'crypto';
import type { Redis, RedisOptions } from 'ioredis';
import type { BrokerSettings } from '../definition';
import type { Log } from '../log';
import { TIMING } from '../timing';
import { pause } from '../wait';
import { loadBullMQ, loadRedis } from './drivers';
import type { Failure, Health, Link } from './link';

/** Answers of a server that is starting, has become a replica, or is busy. They pass, and nothing was changed. */
const TEMPORARY = /^(READONLY|LOADING|MASTERDOWN|CLUSTERDOWN|TRYAGAIN|BUSY)\b/;

export class RedisLink implements Link {
    readonly backend = loadBullMQ().createRedisBackend;
    readonly adding: Link['adding'];
    private readonly adder: Redis;
    private worker: Redis | undefined;
    private renewedAt = -Infinity;

    constructor(
        private readonly broker: BrokerSettings,
        private readonly health: Health,
        private readonly log: Log,
    ) {
        // Rejects at once what was under way when the connection was lost. It is then sent again by whoever still needs it.
        this.adder = this.connect({ enableOfflineQueue: false, maxRetriesPerRequest: 0 });
        // A script that has added its tasks can end. While it waits for an answer, a timer keeps it running.
        this.adder.on('connect', () => this.adder.stream.unref());
        this.adder.on('reconnecting', () => (this.adder as unknown as { reconnectTimeout?: NodeJS.Timeout }).reconnectTimeout?.unref());
        // Without the checks of BullMQ, which write to the console. The workers make them.
        this.adding = { connection: this.adder, skipVersionCheck: true };
    }

    /** Goes on trying until it is recorded that a task has ended, however long that takes. */
    get working(): Link['working'] {
        this.worker ??= this.connect({
            maxRetriesPerRequest: null,
            socketTimeout: TIMING.silenceMs,
            // During a failover a server becomes read-only: connect again, and send the command again.
            reconnectOnError: (error) => {
                if (!error.message.startsWith('READONLY')) return false;
                this.health.bad(error);
                return 2;
            },
        });
        return { connection: this.worker };
    }

    async prepare(): Promise<void> {
        if (this.adder.status !== 'ready') await new Promise((resolve) => this.adder.once('ready', resolve));
        const info = await this.adder.info('memory').catch(() => ''); // may be forbidden
        const policy = /^maxmemory_policy:(\S+)/m.exec(info)?.[1];
        if (!policy || policy === 'noeviction') return;
        const message = `${this.broker.label} can drop tasks without a trace: its maxmemory-policy is '${policy}', but has to be 'noeviction'`;
        this.log.sometimes('Warn', 'memory policy', Infinity, message);
    }

    async usable(): Promise<boolean> {
        return this.adder.status === 'ready';
    }

    failureOf(thrown: unknown): Failure {
        const { name, message, syscall, previousErrors } = thrown as NodeJS.ErrnoException & { previousErrors?: Error[] };
        // "Transaction discarded because of previous errors"
        if (message.startsWith('EXECABORT') && previousErrors?.length) return this.failureOf(previousErrors[0]);
        if (TEMPORARY.test(message) || syscall === 'connect' || syscall === 'getaddrinfo' || /isn't writeable/.test(message)) return 'not sent';
        const lost = /^(MaxRetriesPerRequestError|AbortError)$/.test(name) || message === 'Connection is closed.' || syscall !== undefined;
        return lost ? 'lost' : 'refused';
    }

    renew(): void {
        const now = performance.now();
        if (this.adder.status !== 'ready' || now - this.renewedAt < 1000) return; // it interrupts the calls of others
        this.renewedAt = now;
        this.adder.disconnect(true);
    }

    async exclusively<T>(name: string, work: () => Promise<T>): Promise<T> {
        const key = `kusto-queue:lock:${name}`;
        const token = randomUUID();
        while ((await this.adder.set(key, token, 'PX', 2 * TIMING.callMs, 'NX')) !== 'OK') await pause(20);
        try {
            return await work();
        } finally {
            const release = "if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) end";
            await this.adder.eval(release, 1, key, token).catch(() => undefined); // it expires
        }
    }

    closeWorking(): void {
        this.worker?.disconnect();
        this.worker = undefined;
    }

    private connect(options: RedisOptions): Redis {
        const { Redis } = loadRedis();
        const redis = new Redis(this.broker.url, {
            keepAlive: 10_000,
            connectTimeout: TIMING.callMs,
            retryStrategy: (times) => Math.min(times * 100, 1000),
            ...options,
        });
        redis.setMaxListeners(0); // BullMQ adds some for each of its objects
        redis.on('error', (error) => this.health.bad(error));
        redis.on('ready', () => this.health.connected());
        return redis;
    }
}
