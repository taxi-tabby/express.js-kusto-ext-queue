import { createHash, randomUUID } from 'crypto';
import type { Queue } from 'bullmq';
import type { Redis, RedisOptions } from 'ioredis';
import type { BrokerSettings } from '../definition';
import type { Log } from '../log';
import { TIMING } from '../timing';
import { pause } from '../wait';
import { loadBullMQ, loadRedis } from './drivers';
import { REMOVED_AT_ONCE } from './link';
import type { Failure, Health, Link } from './link';

/** What `ioredis` says, and BullMQ understands. */
const CLOSED = 'Connection is closed.';

/**
 * Answers of a server that is starting or busy, that has become a replica or has lost its own, or that cannot save.
 * They pass, and nothing was changed. Before version 7 they come at the end of another error if a script gets them.
 */
const TEMPORARY = /(^|-)(READONLY|LOADING|MASTERDOWN|CLUSTERDOWN|TRYAGAIN|BUSY|NOREPLICAS|MISCONF)\b/;

export class RedisLink implements Link {
    readonly adding: Link['adding'];
    private readonly adder: Redis;
    /** The scripts of BullMQ by their hashes. */
    private readonly scripts = new Map<string, string>();
    /** Copies that BullMQ has made of a connection, until it is known what for. */
    private readonly copies: Redis[] = [];
    private renewedAt = -Infinity;
    /** When the server last did not accept anything. */
    private refusedAt = -Infinity;

    constructor(
        private readonly broker: BrokerSettings,
        private readonly health: Health,
        private readonly log: Log,
    ) {
        // Rejects at once what was under way when the connection was lost. It is then sent again by whoever still needs it.
        this.adder = this.connect({ enableOfflineQueue: false, maxRetriesPerRequest: 0 });
        const { defineCommand } = this.adder;
        this.adder.defineCommand = (name, definition) => {
            this.scripts.set(createHash('sha1').update(definition.lua).digest('hex'), definition.lua);
            defineCommand.call(this.adder, name, definition);
        };
        // A script that has added its tasks can end. While it waits for an answer, a timer keeps it running.
        this.adder.on('connect', () => this.adder.stream.unref());
        this.adder.on('reconnecting', () => (this.adder as unknown as { reconnectTimeout?: NodeJS.Timeout }).reconnectTimeout?.unref());
        // Without the checks of BullMQ, which write to the console. The workers make them.
        this.adding = { connection: this.adder, skipVersionCheck: true };
    }

    readonly backend: Link['backend'] = (...args) => {
        const backend = loadBullMQ().createRedisBackend(...args);
        const { addFlow, close } = backend;
        // A worker waits for tasks on a copy. When it stops, BullMQ can open that again after it has closed it.
        const copies = this.copies.splice(0);
        backend.close = (force) => {
            for (const copy of copies) copy.connect = () => Promise.reject(new Error(CLOSED));
            return close.call(backend, force);
        };
        // BullMQ adds a group in one transaction, but looks only at its first answer.
        backend.addFlow = async (entries) => {
            if (entries.length > 1) await this.loadScripts().catch(() => undefined); // if that fails, so does the rest
            try {
                const answers = await addFlow.call(backend, entries);
                for (const [error] of answers) if (error) throw error;
                return answers;
            } catch (error) {
                const { previousErrors } = error as { previousErrors?: Error[] };
                throw previousErrors?.[0] ?? error; // instead of "Transaction discarded because of previous errors"
            }
        };
        return backend;
    };

    /**
     * A script that the server does not know fails in a transaction without stopping the others, so a group would lose
     * steps. A server forgets scripts when it is told to, when another one takes over behind a proxy, and since
     * version 7.4 when others use many.
     */
    private async loadScripts(): Promise<void> {
        const hashes = [...this.scripts.keys()];
        const known = (await this.adder.script('EXISTS', ...hashes)) as number[];
        await Promise.all(hashes.filter((_, index) => !known[index]).map((hash) => this.adder.script('LOAD', this.scripts.get(hash)!)));
    }

    /** It goes on trying until it is recorded that a task has ended, however long that takes. */
    openWorking() {
        const connection = this.connect({
            maxRetriesPerRequest: null,
            socketTimeout: TIMING.silenceMs,
            // Connect again, maybe to the server that has taken over, and send the command again.
            reconnectOnError: (error) => {
                if (!TEMPORARY.test(error.message)) return false;
                this.refusedAt = performance.now();
                this.health.bad(error);
                return 2;
            },
        });
        const { duplicate } = connection;
        connection.duplicate = (...args) => {
            const copy = duplicate.apply(connection, args);
            this.copies.push(copy);
            return copy;
        };
        return { options: { connection }, close: () => connection.disconnect() };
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
        const { name, message, syscall } = thrown as NodeJS.ErrnoException;
        // It can be one of several scripts. A new connection sends all of them again.
        if (message.startsWith('NOSCRIPT')) return 'lost';
        if (TEMPORARY.test(message) || syscall === 'connect' || syscall === 'getaddrinfo' || /isn't writeable/.test(message)) return 'not sent';
        const lost = /^(MaxRetriesPerRequestError|AbortError)$/.test(name) || message === CLOSED || syscall !== undefined;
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

    async removeOld(queue: Queue, ended: 'completed' | 'failed', before: number): Promise<void> {
        // Asked first, because `clean()` adds an event each time, and nothing removes those of a queue without tasks.
        const old = await this.adder.zcount(queue.toKey(ended), 0, before);
        for (let left = old; left > 0; left -= REMOVED_AT_ONCE) await queue.clean(Date.now() - before, REMOVED_AT_ONCE, ended);
    }

    private connect(options: RedisOptions): Redis {
        const { Redis } = loadRedis();
        const redis = new Redis(this.broker.url, {
            keepAlive: 10_000,
            connectTimeout: TIMING.callMs,
            disconnectTimeout: 500, // for a server that does not answer; a process can end only afterwards
            // The count begins anew with each connection, also if the server then does not accept anything.
            retryStrategy: (times) => (performance.now() - this.refusedAt < 1000 ? 1000 : Math.min(times * 100, 1000)),
            ...options,
        });
        redis.setMaxListeners(0); // BullMQ adds some for each of its objects
        redis.on('error', (error) => this.health.bad(error));
        redis.on('ready', () => this.health.connected());
        return redis;
    }
}
