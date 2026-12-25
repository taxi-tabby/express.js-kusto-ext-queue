import { writeSync } from 'fs';
import { defineTask, queue } from '../../src';
import { TIMING } from '../../src/timing';

/*
 * A process of its own, which the test kills or waits for. What it is to do comes in the arguments.
 * `run`: works on tasks that never end. `die`: they take the process with them. `add`: only adds one.
 * `look`: adds one and looks at the queue of BullMQ. `stop`: works on one, stops, and tells how long it takes to end.
 * `serve`: has a server that is closed after it has worked on one.
 */
const [scenario, broker, namespace] = process.argv.slice(2);
Object.assign(TIMING, { lockMs: 1000, stalledCheckMs: 400 });

const tell = (text: string): void => void process.stdout.write(`${text}\n`);
const forever = () => new Promise(() => setInterval(() => undefined, 1000));

async function run(name: string): Promise<string> {
    tell(`started ${name}`);
    if (scenario === 'die') process.kill(process.pid, 'SIGKILL');
    if (scenario === 'run') await forever();
    return `did ${name}`;
}

const work = defineTask({ name: 'work', run });
const pay = defineTask({ name: 'pay', once: true, run });
const extension = queue({ tasks: [work, pay], broker, namespace });

async function main(): Promise<void> {
    if (scenario === 'add') return tell(`added ${(await work.delay('it')).id}`);
    if (scenario === 'look') {
        await work.delay('it');
        const [bull] = await extension.queues();
        for (let n = 0; n < 3; n++) tell(`waiting: ${await bull.getWaitingCount()}`);
        return;
    }
    if (scenario === 'stop') {
        extension.start();
        await (await work.delay('it')).get({ timeout: '10s' });
        await extension.stop();
        const stopped = performance.now();
        process.on('exit', () => writeSync(1, `ended ${Math.round(performance.now() - stopped)}ms after stop()\n`));
        return;
    }
    if (scenario !== 'serve') return extension.start();

    const app = require('express')();
    const quiet = () => undefined;
    await extension.onInit!({ app, config: {}, registerMiddleware: quiet, log: { Debug: quiet, Info: tell, Warn: tell, Error: tell } });
    const server = app.listen(0, '127.0.0.1');
    const result = await work.delay('it');
    tell(await result.get({ timeout: '10s' }));
    server.close(() => tell('closed'));
}

main().catch((error) => {
    console.error(error);
    process.exit(1);
});
