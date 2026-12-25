import { Client } from 'pg';
import type { Pool } from 'pg';
import { defineTask, group, queue } from '../../src';
import { Health } from '../../src/brokers/link';
import { PostgresLink } from '../../src/brokers/postgres';
import { Log } from '../../src/log';
import { TIMING } from '../../src/timing';
import { impatiently, recorder } from '../support/breakable';
import { on, sleep, until, workbench } from '../support/brokers';
import { init } from '../support/log';
import { TcpProxy } from '../support/tcpProxy';

/** What only concerns PostgreSQL. */
on('postgres', (broker) => {
    const { open, start, namespace } = workbench(broker);
    const { silenceMs, idleMs } = TIMING;
    afterEach(() => void Object.assign(TIMING, { silenceMs, idleMs }));

    /** As the owner of the database. */
    async function asOwner<T>(work: (client: Client) => Promise<T>): Promise<T> {
        const client = new Client(broker.url);
        await client.connect();
        try {
            return await work(client);
        } finally {
            await client.end();
        }
    }
    const as = (user: string, database?: string): string => {
        const url = new URL(broker.url);
        Object.assign(url, { username: user, password: 'secret' });
        if (database) url.pathname = `/${database}`;
        return url.href;
    };

    test('starting and stopping again and again leaves nothing behind', async () => {
        const work = defineTask({ name: 'work', run: (n: number) => n });
        const { extension } = start([work]);
        const [queue] = await extension.queues();
        const { pool } = (queue as any).backend.connection as { pool: Pool };
        const listeners = pool.listenerCount('error');
        for (let n = 0; n < 4; n++) {
            await expect((await work.delay(n)).get({ timeout: '10s' })).resolves.toBe(n);
            await extension.stop();
            extension.start();
        }
        await extension.stop();
        expect(pool.listenerCount('error')).toBe(listeners);
        expect(pool.options.max).toBe(4);
        await until(() => pool.totalCount === 0); // idle connections are closed
    });

    test('a big group may take longer than an answer usually does', async () => {
        const work = defineTask({ name: 'work', run: (n: number) => n });
        const { extension } = start([work]);
        await extension.queues();
        TIMING.silenceMs = 20;
        const result = await group(Array.from({ length: 1500 }, (_, n) => work.s(n))).delay();
        TIMING.silenceMs = silenceMs;
        await expect(result.status()).resolves.toMatchObject({ state: 'pending' });
    });

    test('a group is not removed while a worker is just taking one of its steps', async () => {
        const work = defineTask({ name: 'work', run: (n: number) => n });
        open([work]);
        const all = await group([0, 1, 2].map((n) => work.s(n))).delay();
        await asOwner(async (client) => {
            await client.query('BEGIN');
            const take = `UPDATE bullmq.job SET state = 'active', lock_token = 'worker', locked_until_ms = $2 WHERE id = $1`;
            await client.query(take, [`work/${all.id}.1`, Date.now() + 60_000]);
            const revoked = all.revoke();
            await sleep(300);
            await client.query('COMMIT');
            await expect(revoked).resolves.toBe(false);
        });
        await expect(all.status()).resolves.toMatchObject({ state: 'pending', progress: { done: 0, failed: 0, total: 3 } });
    });

    describe('an id whose old record somebody else is just removing', () => {
        const { work, ran } = recorder();
        beforeEach(async () => {
            ran.length = 0;
            start([work], { keep: { completed: '1s' } });
            const first = await work.applyAsync('first', { id: 'x' });
            await until(async () => ran.length === 1 && !(await first.status()));
        });
        const record = () => [`${namespace()}.default`, 'work/x'];

        test('is used again when that is done', async () => {
            await asOwner(async (client) => {
                await client.query('BEGIN');
                await client.query('SELECT FROM bullmq.job WHERE queue = $1 AND id = $2 FOR UPDATE', record());
                const adding = work.applyAsync('second', { id: 'x' });
                await sleep(300);
                await client.query('DELETE FROM bullmq.job WHERE queue = $1 AND id = $2', record());
                await client.query('COMMIT');
                await adding;
            });
            await until(() => ran.length === 2);
            expect(ran).toEqual(['first', 'second']);
        });

        test('is not used again if that takes too long, and whoever asked for it hears of it', async () => {
            await asOwner(async (client) => {
                await client.query('BEGIN');
                await client.query('SELECT FROM bullmq.job WHERE queue = $1 AND id = $2 FOR UPDATE', record());
                await expect(impatiently(() => work.applyAsync('second', { id: 'x' }))).rejects.toMatchObject({
                    message: expect.stringMatching(/^\[queue\] work \(x\) was not added: .+ has refused \(its old record cannot be removed\)$/),
                    maybeAdded: false,
                });
                await client.query('ROLLBACK');
            });
            await work.applyAsync('third', { id: 'x' });
            await until(() => ran.length === 2);
            expect(ran).toEqual(['first', 'third']);
        });
    });

    /** What the broker opens for itself, and how to break its connections. */
    function linkOf(name: string, address = broker.url) {
        const url = new URL(address);
        url.searchParams.set('application_name', name);
        const health = new Health('PostgreSQL', new Log());
        const link = new PostgresLink({ kind: 'postgres', url: url.href, label: 'PostgreSQL' }, health);
        const cut = () => asOwner((client) => client.query('SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = $1', [name]));
        return { link, health, cut };
    }

    // BullMQ takes some out of the pool as well, when a worker is made.
    test('a connection that breaks while somebody holds it does not take the process with it', async () => {
        const { link, cut } = linkOf('holder');
        const holding = link.exclusively('something', async () => {
            await cut();
            await sleep(200);
        });
        await expect(holding).rejects.toThrow();
        await expect(link.exclusively('something', async () => 'done')).resolves.toBe('done');
    });

    test('a server that falls silent holds up the ids that are used again only for a while', async () => {
        TIMING.silenceMs = 500;
        const { proxy, url } = await TcpProxy.before(broker.url);
        const { link } = linkOf('silent', url);
        const stalled = proxy.stall('BEGIN');
        const first = link.exclusively('something', async () => 'done').catch((error: Error) => error.message);
        await stalled;
        await expect(first).resolves.toMatch(/timeout/);
        await expect(link.exclusively('something', async () => 'done')).resolves.toBe('done');
        await proxy.down();
    });

    test('a connection that breaks while nobody uses it leaves an error without its password', async () => {
        TIMING.idleMs = 10_000; // or it may be closed before it can break
        const { link, health, cut } = linkOf('idle');
        await expect(link.usable()).resolves.toBe(true);
        await cut();
        const problem = await until(() => health.problem);
        expect(problem.message).toMatch(/terminat/);
        expect(problem).not.toHaveProperty('client');
    });

    test('what BullMQ gets is a pool in every respect', () => {
        const { connection } = linkOf('pool').link.adding;
        expect(connection.constructor.name).toMatch(/Pool$/);
        expect(connection.toString()).toBe('[object Object]');
    });

    async function dropUser(client: Client): Promise<void> {
        await client.query(`DROP OWNED BY kusto_user`).catch(() => undefined); // there is none
        await client.query(`DROP ROLE IF EXISTS kusto_user`);
    }
    afterAll(() => asOwner(dropUser));

    test('a user who may not create the tables can use those that are there', async () => {
        const work = defineTask({ name: 'work', run: (text: string) => `did ${text}` });
        await open([work]).extension.queues();
        await asOwner(async (client) => {
            await dropUser(client);
            await client.query(`CREATE ROLE kusto_user LOGIN PASSWORD 'secret'`);
            await client.query(`GRANT USAGE ON SCHEMA bullmq TO kusto_user`);
            await client.query(`GRANT ALL ON ALL TABLES IN SCHEMA bullmq TO kusto_user`);
            await client.query(`GRANT ALL ON ALL SEQUENCES IN SCHEMA bullmq TO kusto_user`);
        });
        const { log } = start([work], { broker: as('kusto_user') });
        await expect((await work.delay('it')).get({ timeout: '10s' })).resolves.toBe('did it');
        expect(log.at('Error')).toEqual([]);
    });

    test('without tables, and without the right to create them, it says so', async () => {
        await asOwner(async (client) => {
            await client.query(`DROP DATABASE IF EXISTS kusto_empty`);
            await client.query(`CREATE DATABASE kusto_empty`);
            await client.query(`DROP ROLE IF EXISTS kusto_guest`);
            await client.query(`CREATE ROLE kusto_guest LOGIN PASSWORD 'secret'`);
        });
        const work = defineTask({ name: 'work', run: () => null });
        const extension = queue({ tasks: [work], broker: as('kusto_guest', 'kusto_empty') });
        const log = init(extension);
        extension.start();
        await until(() => log.at('Error').length > 0);
        expect(log.at('Error')).toEqual([expect.stringMatching(/trying again: there is no schema "bullmq" yet, and this user is not allowed to create it/)]);
        await extension.stop(0);
        // It goes on trying, so it finds what somebody creates later.
        await asOwner(async (client) => {
            await client.query(`DROP DATABASE kusto_empty WITH (FORCE)`);
            await client.query(`DROP ROLE kusto_guest`);
        });
    });
});
