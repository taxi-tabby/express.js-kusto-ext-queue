import * as http from 'http';
import type { AddressInfo } from 'net';
import { defineTask, queue } from '../src';
import type { Duration, QueueExtension, TaskOptions } from '../src';
import { MemoryBroker } from '../src/brokers/memory';
import { gate, until } from './support/brokers';
import { recordingLog } from './support/log';

const servers = new Set<http.Server>();
const extensions = new Set<QueueExtension>();
const agent = new http.Agent({ keepAlive: true });

afterEach(async () => {
    for (const extension of extensions) await extension.stop(0);
    extensions.clear();
    for (const server of servers) {
        server.closeAllConnections();
        await new Promise((resolve) => server.close(resolve));
    }
    servers.clear();
});
afterAll(() => agent.destroy());

/** Set up an app the way the core does: `onInit` first, `app.listen` later. */
async function boot(expressPackage = 'express', run: TaskOptions<any, any>['run'] = () => null) {
    // eslint-disable-next-line @typescript-eslint/no-require-imports
    const app = require(expressPackage)();
    const log = recordingLog();
    const ran: unknown[] = [];
    const task = defineTask<any, any>({ name: 'work', run: (data, context) => (ran.push(data), run(data, context)) });
    const extension = queue({ tasks: [task], broker: 'memory' });
    extensions.add(extension);
    await extension.onInit!({ app, config: {}, registerMiddleware: (mw) => app.use(mw), log });
    const listen = (port = 0) =>
        new Promise<http.Server>((resolve, reject) => {
            const server: http.Server = app.listen(port, '127.0.0.1');
            servers.add(server);
            server.once('listening', () => setImmediate(resolve, server));
            server.once('error', reject);
        });
    /** Adds a task and tells whether it is run. */
    const works = async (): Promise<boolean> => {
        const before = ran.length;
        const result = await task.delay('probe');
        await new Promise((resolve) => setTimeout(resolve, 50));
        if (ran.length === before) await result.revoke();
        return ran.length > before;
    };
    return { app, extension, task, log, ran, listen, works };
}

const portOf = (server: http.Server) => (server.address() as AddressInfo).port;
const get = (server: http.Server) =>
    new Promise<string>((resolve, reject) => {
        http.get({ port: portOf(server), host: '127.0.0.1', agent }, (res) => {
            let body = '';
            res.on('data', (chunk) => (body += chunk)).on('end', () => resolve(body));
        }).on('error', reject);
    });

describe.each([
    ['Express 5', 'express'],
    ['Express 4', 'express4'],
])('%s', (_label, expressPackage) => {
    test('onShutdown waits for a running task and takes no more', async () => {
        const running = gate();
        const { extension, task, ran, log, listen, works } = await boot(expressPackage, () => running.opened);
        await listen();
        await task.delay('long');
        await until(() => ran.length > 0);
        let ended = false;
        const context = { graceMs: 5000, drained: Promise.resolve(true), log };
        const done = Promise.resolve(extension.onShutdown!(context)).then(() => (ended = true));
        expect(await works()).toBe(false);
        expect(ended).toBe(false);
        running.open();
        await done;
    });

    test('onShutdown reports a task that a request still running has added to the memory broker', async () => {
        const { extension, task, log, listen } = await boot(expressPackage);
        await listen();
        let drain!: (all: boolean) => void;
        const drained = new Promise<boolean>((resolve) => (drain = resolve));
        const done = extension.onShutdown!({ graceMs: 5000, drained, log });
        await new Promise((resolve) => setTimeout(resolve, 50));
        await task.delay('late');
        drain(true);
        await done;
        expect(log.at('Warn').join()).toMatch(/will be lost/);
    });

    test('works on tasks while the server is listening, also on those that were added before', async () => {
        const { app, task, ran, works } = await boot(expressPackage);
        await task.delay('early');
        expect(await works()).toBe(false);

        const callback = jest.fn();
        const server: http.Server = app.listen(0, '127.0.0.1', callback);
        servers.add(server);
        await until(() => ran.length > 0);
        expect(ran).toEqual(['early']);
        expect(callback).toHaveBeenCalledTimes(1);
        app.get('/', (_req: unknown, res: http.ServerResponse) => res.end('hello'));
        await expect(get(server)).resolves.toBe('hello');
    });

    test('a port that is taken starts nothing', async () => {
        const blocker = http.createServer();
        servers.add(blocker);
        await new Promise<void>((resolve) => blocker.listen(0, '127.0.0.1', resolve));
        const { listen, works } = await boot(expressPackage);
        await expect(listen(portOf(blocker))).rejects.toMatchObject({ code: 'EADDRINUSE' });
        expect(await works()).toBe(false);
    });

    test('server.close() takes no more tasks, although a request is still under way, and a running one can end', async () => {
        const [finish, answer] = [gate(), gate()];
        const { app, task, listen, works, log, ran } = await boot(expressPackage, (data) => (data === 'long' ? finish.opened.then(() => 'done') : null));
        const arrived = new Promise<void>((resolve) => {
            app.get('/', (_req: unknown, res: http.ServerResponse) => {
                resolve();
                void answer.opened.then(() => res.end('hello'));
            });
        });
        const server = await listen();
        const response = get(server);
        await arrived;
        const long = await task.delay('long');
        await until(() => ran.length === 1);
        const closed = jest.fn();
        server.once('close', closed);

        const callback = new Promise<void>((resolve) => server.close(() => resolve()));
        expect(await works()).toBe(false);
        expect(closed).not.toHaveBeenCalled();
        expect(log.at('Info').at(-1)).toMatch(/takes no more tasks, still running: work \(.+\)$/);
        finish.open();
        await expect(long.get({ timeout: '5s' })).resolves.toBe('done');

        answer.open();
        await expect(response).resolves.toBe('hello');
        server.closeAllConnections();
        await callback; // the caller's callback still arrives
        expect(closed).toHaveBeenCalledTimes(1);
    });

    test('listening again, as Core.restart() does, works again', async () => {
        const { listen, works } = await boot(expressPackage);
        const first = await listen();
        expect(await works()).toBe(true);
        await new Promise((resolve) => first.close(resolve));
        expect(await works()).toBe(false);
        await listen();
        expect(await works()).toBe(true);
        first.close(() => undefined); // a second close of the old server is not about the new one
        expect(await works()).toBe(true);
    });
});

test('with two servers it works until the last one closes', async () => {
    const { listen, works, log } = await boot();
    const [a, b] = [await listen(), await listen()];
    a.close();
    expect(await works()).toBe(true);
    b.close();
    expect(await works()).toBe(false);
    expect(log.at('Info').filter((line) => /works on/.test(line))).toHaveLength(1);
});

test('a server that closes and then listens again works again, also if it was closed in another way', async () => {
    const { listen, works } = await boot();
    const server = await listen();
    await new Promise<void>((resolve) => http.Server.prototype.close.call(server, () => resolve()));
    expect(await works()).toBe(false);
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
    expect(await works()).toBe(true);
});

test('stop() waits for a running task while the server is closing, as in Promise.all([stop(), drain()])', async () => {
    const finish = gate();
    const { extension, task, listen } = await boot('express', () => finish.opened);
    const server = await listen();
    const result = await task.delay();
    await until(async () => (await result.status())?.state === 'started');
    await new Promise((resolve) => server.close(resolve));
    let stopped: boolean | undefined;
    const stopping = extension.stop(20_000).then((value) => (stopped = value));
    await new Promise((resolve) => setTimeout(resolve, 50));
    expect(stopped).toBeUndefined();
    finish.open();
    await stopping;
    expect(stopped).toBe(true);
    await expect(result.status()).resolves.toMatchObject({ state: 'success' });
});

test('a second stop() can only shorten the time that the first one has given', async () => {
    const { extension, task } = await boot('express', (_data, { signal }) => new Promise((resolve) => signal.addEventListener('abort', resolve)));
    extension.start();
    const result = await task.delay();
    await until(async () => (await result.status())?.state === 'started');
    const asked = Date.now();
    const answers = Promise.all([extension.stop(5000), extension.stop(200), extension.stop(5000)]);
    await expect(answers).resolves.toEqual([false, false, false]);
    expect(Date.now() - asked).toBeLessThan(1500);
    await expect(extension.stop()).resolves.toBe(false);
});

describe('the grace of stop()', () => {
    const { SHUTDOWN_DRAIN_MS } = process.env;
    afterEach(() => {
        if (SHUTDOWN_DRAIN_MS === undefined) delete process.env.SHUTDOWN_DRAIN_MS;
        else process.env.SHUTDOWN_DRAIN_MS = SHUTDOWN_DRAIN_MS;
    });

    /** How long it takes until the signal of a running task is aborted, or `undefined` if that does not happen in this time. */
    async function graceOf(argument?: Duration, waitMs = 500): Promise<number | undefined> {
        let abortedAt: number | undefined;
        const { extension, task } = await boot('express', (_data, { signal }) =>
            new Promise((resolve) => signal.addEventListener('abort', () => resolve((abortedAt = Date.now())))),
        ); // prettier-ignore
        extension.start();
        const result = await task.delay();
        await until(async () => (await result.status())?.state === 'started');
        const asked = Date.now();
        void extension.stop(argument);
        await new Promise((resolve) => setTimeout(resolve, waitMs));
        return abortedAt && abortedAt - asked;
    }

    test('is that of Core.drain(), unless it is given', async () => {
        process.env.SHUTDOWN_DRAIN_MS = '500';
        const [fromEnvironment, ...given] = await Promise.all([undefined, 0, 100, '100ms' as const].map((grace) => graceOf(grace, 1500)));
        expect(fromEnvironment).toBeGreaterThanOrEqual(490);
        for (const grace of given) expect(grace).toBeLessThan(400);
    });

    test.each(['', 'abc', '-1', '1.5', '99999999999'])('SHUTDOWN_DRAIN_MS=%j does not mean "none at all"', async (value) => {
        process.env.SHUTDOWN_DRAIN_MS = value;
        await expect(graceOf()).resolves.toBeUndefined();
    });

    test.each([-1, NaN, '5' as any, 1e12])('neither does stop(%p)', async (value) => {
        delete process.env.SHUTDOWN_DRAIN_MS;
        await expect(graceOf(value)).resolves.toBeUndefined();
    });

    test('is the usual one if it makes no sense, and the log says so', async () => {
        process.env.SHUTDOWN_DRAIN_MS = '1234';
        const { extension, log } = await boot();
        extension.start();
        await expect(extension.stop('5 seconds' as any)).resolves.toBe(true);
        expect(log.at('Warn')).toEqual([`[queue] stop() waits for 1234ms: its grace must be a duration such as '5s', or milliseconds, got '5 seconds'`]);
    });
});

test('a worker that does not stop as it should does not take the process with it', async () => {
    const close = () => Promise.reject(new Error('the worker is stuck'));
    const work = jest.spyOn(MemoryBroker.prototype, 'work').mockReturnValue({ halt: () => undefined, idle: async () => undefined, close });
    const { listen, log } = await boot();
    const server = await listen();
    await new Promise((resolve) => server.close(resolve));
    await until(() => log.at('Error').length > 0, 1000);
    expect(log.lines.at(-1)).toMatchObject({ level: 'Error', message: '[queue] could not stop working', meta: { error: { message: 'the worker is stuck' } } });
    work.mockRestore();
    extensions.clear();
});

test('stop() says how many tasks a memory broker takes with it', async () => {
    const { extension, task, log } = await boot();
    await task.delay();
    await task.applyAsync(undefined, { countdown: '1h' });
    await extension.stop();
    expect(log.at('Warn')).toEqual([expect.stringMatching(/2 tasks have not ended, and will be lost with this process: broker is 'memory'/)]);
});
