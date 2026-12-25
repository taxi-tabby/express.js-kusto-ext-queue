import { defineTask, queue } from '../src';
import { init, printed } from './support/log';

const task = (options: object = {}): any => defineTask({ name: 'mail.send', run: () => null, ...options });

function refused(options: object): string {
    try {
        queue(options as any);
    } catch (error) {
        return (error as Error).message;
    }
    throw new Error('the configuration was accepted');
}

function refusedAtStart(options: object): string {
    const extension = queue({ tasks: [task()], ...options } as any);
    try {
        init(extension);
    } catch (error) {
        return (error as Error).message;
    }
    throw new Error('the configuration was accepted');
}

describe('tasks', () => {
    test.each<[string, object, RegExp]>([
        ['no list', {}, /tasks must be an array of defineTask\(\) results, got undefined/],
        ['a missing import', { tasks: [task(), undefined] }, /tasks\[1\]: must be a defineTask\(\) result, got undefined \(a wrong or circular import\?\)/],
        ['a plain object', { tasks: [{ name: 'a', run() {} }] }, /tasks\[0\]: must be a defineTask\(\) result/],
        ['a module instead of its default export', { tasks: [{ default: task() }] }, /tasks\[0\]: must be a defineTask\(\) result/],
        ['no name', { tasks: [task({ name: undefined })] }, /tasks\[0\]: name must consist of .*, got undefined/],
        ['a name with a space', { tasks: [task({ name: 'mail send' })] }, /tasks\[0\]: name must consist of .*, got 'mail send'/],
        ['a name with a slash', { tasks: [task({ name: 'mail/send' })] }, /got 'mail\/send'/],
        ['a name used twice', { tasks: [task(), task()] }, /tasks\[1\]: the name "mail\.send" is used more than once/],
        ['no function', { tasks: [task({ run: undefined })] }, /task "mail\.send": run must be a function, got undefined/],
        ['an unknown queue', { tasks: [task({ queue: 'heavy' })], queues: { slow: {} } }, /task "mail\.send": there is no queue "heavy", only: default, slow/],
        ['negative retries', { tasks: [task({ retries: -1 })] }, /retries must be a whole number from 0, got -1/],
        ['retries as text', { tasks: [task({ retries: '3' })] }, /retries must be a whole number from 0, got '3'/],
        ['a retryDelay without retries', { tasks: [task({ retryDelay: '10s' })] }, /retryDelay has no effect without retries/],
        ['a retryDelay without a unit', { tasks: [task({ retries: 1, retryDelay: '10' })] }, /retryDelay must be a duration such as '5s'.*, got '10'/],
        ['a timeout in seconds', { tasks: [task({ timeout: 30 })] }, /timeout 30 would be milliseconds; write '30s' or '30ms'/],
        ['a timeout of zero', { tasks: [task({ timeout: 0 })] }, /timeout must be a duration such as '30s'.*, got 0/],
        ['a timeout no timer can hold', { tasks: [task({ timeout: '30d' })] }, /timeout can be at most 24 days, got '30d'/],
        ['once as text', { tasks: [task({ once: 'yes' })] }, /once must be true or false, got 'yes'/],
        ['once with retries', { tasks: [task({ once: true, retries: 2 })] }, /once means it never runs again, so retries must be 0, got 2/],
    ])('refuses %s', (_what, options, message) => {
        expect(refused(options)).toMatch(message);
    });

    test('accepts everything a task can have', () => {
        const all = { queue: 'heavy', retries: 5, retryDelay: 1500, timeout: '24d' };
        expect(() => queue({ tasks: [task(all), task({ name: 'pay', once: true, retries: 0 })], queues: { heavy: {} } })).not.toThrow();
    });
});

describe('queues and what is kept', () => {
    const tasks = [task()];
    test.each<[string, object, RegExp]>([
        ['a list', { queues: ['heavy'] }, /queues must be an object such as \{ heavy: \{ concurrency: 1 \} \}/],
        ['an upper-case name', { queues: { Heavy: {} } }, /queue "Heavy": the name must consist of a-z, 0-9, _ and -/],
        ['a name with a dot', { queues: { 'a.b': {} } }, /queue "a\.b": the name must consist of/],
        ['the name off', { queues: { off: {} } }, /queue "off": the name is taken, worker: 'off' means no queue/],
        ['a queue that is not an object', { queues: { heavy: 3 } }, /queue "heavy": must be an object, got 3/],
        ['no concurrency at all', { queues: { heavy: { concurrency: 0 } } }, /queue "heavy": concurrency must be a whole number from 1, got 0/],
        ['half a job at a time', { queues: { heavy: { concurrency: 1.5 } } }, /concurrency must be a whole number from 1, got 1\.5/],
        ['a rate limit without max', { queues: { heavy: { rateLimit: { per: '1s' } } } }, /queue "heavy": rateLimit\.max must be a whole number from 1, got undefined/],
        ['a rate limit without per', { queues: { heavy: { rateLimit: { max: 5 } } } }, /queue "heavy": rateLimit\.per must be a duration such as '1m'.*, got undefined/],
        ['keeping for no time', { keep: { completed: 0 } }, /keep\.completed must be a duration such as '1h'.*, got 0/],
        ['keeping for a number of days', { keep: { failed: 7 } }, /keep\.failed 7 would be milliseconds; write '7s' or '7ms'/],
        ['a namespace with a dot', { namespace: 'my.shop' }, /namespace must consist of a-z, 0-9, _ and -, got 'my\.shop'/],
    ])('refuses %s', (_what, options, message) => {
        expect(refused({ tasks, ...options })).toMatch(message);
    });

    test('accepts everything they can have', () => {
        const queues = { default: { concurrency: 20 }, 'slow_2-x': { concurrency: 1, rateLimit: { max: 5, per: '1m' as const } } };
        expect(() => queue({ tasks, queues, keep: { completed: '5m', failed: '30d' }, namespace: 'shop-1' })).not.toThrow();
    });
});

test('reports every problem at once', () => {
    const message = refused({ tasks: [task({ timeout: 5, retries: -1 }), undefined], queues: { Big: {} }, namespace: '!' });
    expect(message.split('\n')).toEqual([
        '[queue] invalid configuration:',
        expect.stringContaining('namespace'),
        expect.stringContaining('queue "Big"'),
        expect.stringContaining('retries'),
        expect.stringContaining('timeout'),
        expect.stringContaining('tasks[1]'),
    ]);
});

describe('broker and worker', () => {
    const { NODE_ENV } = process.env;
    afterEach(() => void (process.env.NODE_ENV = NODE_ENV));

    test.each<[string, object, RegExp]>([
        ['an address of something else', { broker: 'mysql://root:hunter2@db/app' }, /broker must be .*redis:\/\/.*postgres:\/\/.*, got a mysql: address/],
        ['text that is not an address', { broker: 'localhost:hunter2' }, /broker must be .*redis:\/\//],
        ['an address without a host', { broker: 'redis://' }, /broker must be .*redis:\/\//],
        ['something else than text', { broker: { host: 'x' } }, /broker must be .*redis:\/\//],
        ['the address of PgBouncer', { broker: 'postgres://app:hunter2@pool:6543/app?pgbouncer=true' }, /broker goes through PgBouncer.*direct address/],
        ['an unknown queue', { broker: 'redis://localhost', worker: 'default,heavy' }, /worker: there is no queue "heavy", only: default/],
        ['a worker that is on', { broker: 'redis://localhost', worker: 'true' }, /worker: there is no queue "true", only: default \(leave it out for all of them, 'off' for none\)/],
        ['no worker for the memory broker', { worker: 'off' }, /worker must be left out with the memory broker/],
        ['some queues of the memory broker', { broker: 'memory', worker: 'heavy', queues: { heavy: {} } }, /worker must be left out with the memory broker/],
    ])('refuses %s', (_what, options, message) => {
        const said = refusedAtStart(options);
        expect(said).toMatch(message);
        expect(said).not.toContain('hunter2');
    });

    test('refuses production without a broker, also when the variable is empty', () => {
        process.env.NODE_ENV = 'production';
        for (const broker of [undefined, '', '  ']) {
            expect(refusedAtStart({ broker })).toMatch(/broker is not set, .*NODE_ENV=production.*'memory'/);
        }
    });

    test('takes the memory broker in production when it is asked for', () => {
        process.env.NODE_ENV = 'production';
        expect(() => init(queue({ tasks: [task()], broker: 'memory' }))).not.toThrow();
    });

    test('takes the memory broker in development and says so', () => {
        const log = init(queue({ tasks: [task()], broker: '', worker: '' }));
        expect(log.at('Warn')).toEqual([expect.stringMatching(/broker is not set.*memory.*lost/)]);
    });

    test('reports every problem at once', () => {
        expect(refusedAtStart({ broker: 'mysql://x/y', worker: 'heavy' }).split('\n')).toHaveLength(3);
    });

    test('a definition without broker and worker can always be loaded, as the build does it', () => {
        process.env.NODE_ENV = 'production';
        expect(() => queue({ tasks: [task()], broker: undefined, worker: 'nonsense' })).not.toThrow();
    });

    test.each([
        ['ioredis', 'Redis', 'redis://localhost'],
        ['pg', 'PostgreSQL', 'postgres://localhost/app'],
    ])('reports with the other problems that %s is not installed', (name, product, broker) => {
        jest.doMock(name, () => {
            throw Object.assign(new Error(`Cannot find module '${name}'`), { code: 'MODULE_NOT_FOUND' });
        });
        const message = refusedAtStart({ broker, worker: 'heavy' });
        jest.dontMock(name);
        expect(message).toContain(`broker is a ${product} address, but the package '${name}' is not installed: npm install ${name}`);
        expect(message).toContain('there is no queue "heavy"');
    });

    test('never writes the password of the broker', () => {
        const log = init(queue({ tasks: [task()], broker: 'postgres://app:hunter2@127.0.0.1:1/app?sslpassword=hunter2' }));
        expect(printed(log)).not.toContain('hunter2');
    });
});

describe('applyAsync', () => {
    test.each<[string, object, RegExp]>([
        ['both', { countdown: '1s', eta: new Date() }, /set `countdown` or `eta`, not both/],
        ['a countdown in seconds', { countdown: 10 }, /countdown 10 would be milliseconds; write '10s' or '10ms'/],
        ['a negative countdown', { countdown: -1 }, /countdown must be a duration/],
        ['an eta that is not a Date', { eta: '2026-12-31' }, /eta must be a valid Date, got '2026-12-31'/],
        ['an invalid Date', { eta: new Date('x') }, /eta must be a valid Date/],
        ['more than ten years', { countdown: '4000d' }, /at most 10 years/],
        ['an empty id', { id: '' }, /id must be text of 1 to 200 characters, got ''/],
        ['a number as the id', { id: 42 }, /id must be text of 1 to 200 characters, got 42/],
        ['an endless id', { id: 'x'.repeat(201) }, /id must be text of 1 to 200 characters/],
        ['an id that would write a line of its own in the log', { id: 'a\nb' }, /id contains a line break or another control character$/],
        ['an id that would colour the log', { id: 'a\u001b[31mb' }, /id contains a line break or another control character$/],
        ['an id with a rare line break', { id: 'a\u2028b' }, /id contains a line break or another control character$/],
        ['half an emoji as the id', { id: '👍'.slice(0, 1) }, /id contains half of a character/],
    ])('refuses %s', async (_what, options, message) => {
        const note = task();
        queue({ tasks: [note], broker: 'memory' });
        await expect(note.applyAsync(1, options)).rejects.toThrow(message);
    });
});
