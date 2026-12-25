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

/**
 * In front of the script with which BullMQ removes a job: only if it is there and in one of the states, which BullMQ does
 * not check. What was waiting a moment ago can have ended since, and the other way round. BullMQ looks for locks, but not
 * behind a step that has ended: a chord fails while others in it are still running, or have not even begun.
 */
const REMOVE_ONLY = `
local score = redis.call('ZSCORE', ARGV[3] .. 'completed', ARGV[1]) or redis.call('ZSCORE', ARGV[3] .. 'failed', ARGV[1])
local function isInUse(job)
    local open = redis.call('SMEMBERS', job .. ':dependencies')
    if redis.call('EXISTS', job .. ':lock') == 1 or (score and #open > 0) then
        return true
    end
    local done, ignored = redis.call('HKEYS', job .. ':processed'), redis.call('HKEYS', job .. ':failed')
    for _, steps in ipairs({ open, done, ignored, redis.call('ZRANGE', job .. ':unsuccessful', 0, -1) }) do
        for _, step in ipairs(steps) do
            if isInUse(step) then
                return true
            end
        end
    end
    return false
end
if redis.call('EXISTS', KEYS[1]) == 0 or (score ~= false) ~= (ARGV[4] == 'ended') or isInUse(KEYS[1]) then
    return 0
end
`;

export class RedisLink implements Link {
    readonly adding: Link['adding'];
    private readonly adder: Redis & { kustoRemove?(...keysAndArguments: (string | number)[]): Promise<number> };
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
        /** Whether to connect again when the connection for adding is lost. */
        lasting: () => boolean,
    ) {
        this.adder = this.connect({
            lazyConnect: true,
            // Rejects at once what was under way when the connection was lost. It is then sent again by whoever still needs it.
            enableOfflineQueue: false,
            maxRetriesPerRequest: 0,
            retryStrategy: (times) => (lasting() ? this.pauseMs(times) : null),
        });
        const { defineCommand } = this.adder;
        this.adder.defineCommand = (name, definition) => {
            this.scripts.set(createHash('sha1').update(definition.lua).digest('hex'), definition.lua);
            defineCommand.call(this.adder, name, definition);
            if (!name.startsWith('removeJob:')) return;
            defineCommand.call(this.adder, 'kustoRemove', { numberOfKeys: definition.numberOfKeys, lua: REMOVE_ONLY + definition.lua });
        };
        keepRunningForAnswers(this.adder);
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
            endCleanly(copy);
            this.copies.push(copy);
            return copy;
        };
        return { options: { connection }, close: () => connection.disconnect() };
    }

    async prepare(): Promise<void> {
        if (this.adder.status !== 'ready') {
            await this.adder.connect().catch((error) => {
                throw this.health.problem ?? error; // it only says that the connection is closed
            });
        }
        const info = await this.adder.info('memory').catch((error) => {
            if (this.failureOf(error) === 'refused') return ''; // it may be forbidden
            throw this.health.problem ?? error; // some versions are ready for a moment even if the password is wrong
        });
        const policy = /^maxmemory_policy:(\S+)/m.exec(info)?.[1];
        if (!policy || policy === 'noeviction') return;
        const message = `${this.broker.label} can drop tasks without a trace: its maxmemory-policy is '${policy}', but has to be 'noeviction'`;
        this.log.sometimes('Warn', 'memory policy', Infinity, message);
    }

    async usable(): Promise<boolean> {
        if (this.adder.status === 'end') this.adder.connect().catch(() => undefined); // it was lost while nobody needed it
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

    async remove(queue: Queue, id: string, which: 'waiting' | 'ended'): Promise<boolean> {
        const keys = [queue.toKey(id), queue.toKey('repeat')];
        return (await this.adder.kustoRemove!(...keys, id, 1, queue.toKey(''), which)) === 1; // 0: it is not, or something of it is in use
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
            socketTimeout: TIMING.silenceMs, // also for the first answer: a proxy accepts connections while its server is away
            disconnectTimeout: 500, // for a server that does not answer; a process can end only afterwards
            retryStrategy: (times) => this.pauseMs(times),
            ...options,
        });
        endCleanly(redis);
        redis.setMaxListeners(Infinity); // BullMQ adds some for each of its objects, and then to this number as well
        redis.on('error', (error) => this.health.bad(error));
        redis.on('ready', () => this.health.connected());
        return redis;
    }

    /** Before the next try. The count begins anew with each connection, also if the server then does not accept anything. */
    private pauseMs(times: number): number {
        return performance.now() - this.refusedAt < 1000 ? 1000 : Math.min(times * 100, 1000);
    }
}

/** What `ioredis` does not show. */
interface Hidden {
    connector?: { stream?: unknown };
    reconnectTimeout?: NodeJS.Timeout;
    socketTimeoutTimer?: NodeJS.Timeout;
    flushQueue?(error: Error): void;
}

/** A script that has added its tasks can end, but not before the answer to what it has asked. */
function keepRunningForAnswers(redis: Redis): void {
    let asked = 0;
    const update = () => (asked > 0 ? redis.stream?.ref() : redis.stream?.unref());
    const { sendCommand } = redis;
    redis.sendCommand = (command, ...rest) => {
        if (asked++ === 0) update();
        const answered = () => {
            if (--asked === 0) update();
        };
        command.promise.then(answered, answered);
        return sendCommand.call(redis, command, ...rest);
    };
    redis.on('connect', update);
    redis.on('reconnecting', () => (redis as unknown as Hidden).reconnectTimeout?.unref());
}

/** So that nothing keeps the process running after the end of a connection. */
function endCleanly(redis: Redis): void {
    const hidden = redis as unknown as Hidden;
    const { disconnect } = redis;
    redis.disconnect = (reconnect) => {
        if (redis.status !== 'reconnecting' || reconnect) return disconnect.call(redis, reconnect);
        // Before version 6.2 it would not tell anybody that this is the end.
        clearTimeout(hidden.reconnectTimeout);
        redis.status = 'end';
        process.nextTick(() => redis.emit('end'));
        hidden.flushQueue?.(new Error(CLOSED));
    };
    redis.on('close', () => {
        // Or `disconnect()` would wait half a second for the end of what has ended.
        if (hidden.connector) hidden.connector.stream = undefined;
        // Before version 6 it goes on waiting for data, for as long as `socketTimeout`, and then ends the connection that came next.
        clearTimeout(hidden.socketTimeoutTimer);
        hidden.socketTimeoutTimer = undefined;
    });
}
