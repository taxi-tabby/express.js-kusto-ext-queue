# @expressjs-kusto/queue

Background tasks for the [Express.js-Kusto](https://github.com/taxi-tabby/express.js-kusto) framework, in the style of
Python's [Celery](https://docs.celeryq.dev). Whatever a request need not wait for, such as mails, reports or calls to
other services, becomes a task. It is kept in Redis or PostgreSQL until this or another process has done it: tried again
if it fails, and taken over if a process dies. No changes to framework core.

```typescript
await sendMail.delay({ to: user.email, subject: 'Welcome' });
```

[BullMQ](https://docs.bullmq.io) does the work underneath.

## Setup

Requires an Express.js-Kusto project with the extension system (`src/app/extensions/`) and Node.js 20 or later. The
tasks are kept in Redis 6.2 or later, Valkey, or PostgreSQL 13 or later. Development needs none of them.

```bash
npm install @expressjs-kusto/queue ioredis   # for Redis or Valkey
npm install @expressjs-kusto/queue pg        # for PostgreSQL
```

If your project already has `ioredis` or `pg`, it must be at least version 5.4.2 or 8.13.

### 1. Define a task

```typescript
// src/app/tasks/sendMail.ts
import { defineTask } from '@expressjs-kusto/queue';

export default defineTask({
    name: 'mail.send',
    retries: 5,
    timeout: '30s',
    async run({ to, subject }: { to: string; subject: string }, { signal }) {
        const response = await fetch(process.env.MAIL_API!, {
            method: 'POST',
            headers: { 'content-type': 'application/json' },
            body: JSON.stringify({ to, subject }),
            signal,
        });
        if (!response.ok) throw new Error(`the mail service answered ${response.status}`);
    },
});
```

### 2. Activate the extension

```typescript
// src/app/extensions/queue.ts
import { queue } from '@expressjs-kusto/queue';
import sendMail from '../tasks/sendMail';

export default queue({
    broker: process.env.QUEUE_BROKER,
    worker: process.env.QUEUE_WORKER,
    tasks: [sendMail],
});
```

Tasks are imported and listed by hand because the production build is one bundle: there is no folder left to scan at
runtime.

Everything is checked at boot. A duplicate name, an unknown queue or an address that makes no sense refuses to boot,
with a message that lists what is wrong. The work begins when the server is listening, so `kusto extensions build` and
other scripts that load this file run no tasks. The build does load your task files, though: open connections when a
task first needs them, not at the top of the file, or the open connection keeps the build from ending.

### 3. Say where the tasks are kept

| `QUEUE_BROKER` | |
|---|---|
| `redis://user:password@host:6379/0` | [Redis](#redis) or Valkey. With TLS: `rediss://…`. |
| `postgres://user:password@host:5432/app` | [PostgreSQL](#postgresql). It can be the database of your app, and the address you give Prisma works as it is. With TLS: `…/app?sslmode=verify-full`. |
| not set | In memory. Waiting tasks are lost when the process ends, so with `NODE_ENV=production` the server refuses to start. |
| `memory` | The same, but you have said that you mean it: it starts in production too. |

A server also starts while its broker is away. It goes on trying to reach it, about every ten seconds in the end.

### 4. Add it in a route

```typescript
// src/app/routes/invitations/route.ts
import { ExpressRouter } from '@lib/http/routing/expressRouter';
import sendMail from '@app/tasks/sendMail';

const router = new ExpressRouter();

router.POST(async (req, res) => {
    const { id } = await sendMail.delay({ to: req.body.email, subject: 'You are invited' });
    res.status(202).json({ id });
});

export default router.build();
```

### 5. Wait for running tasks when the server stops

With core 0.7.0 and version 0.2.0 of this extension, or later ones, there is nothing to add if your `src/index.ts` calls
`app.shutdown()` when it gets a stop signal, as in every project created since then. It waits for your tasks, together with the running requests and all other extensions, and
disconnects the database last. In development (`NODE_ENV=development`) that file ends at once instead.

If `src/index.ts` was made by an older core, first update this extension to 0.2.0 or later, then replace its shutdown function, or add
[the current one](https://github.com/taxi-tabby/express.js-kusto/blob/main/docs/01-core-architecture.md#서버-수명-keep-alive-와-종료-드레인).

With core 0.6 or earlier, or version 0.1.0 of this extension, see [Older versions](#older-versions).

Without this no task is lost either, but one that was running starts again from the beginning, up to 45 seconds later.

## Tasks

| Option | | Default |
|---|---|---|
| `name` | Unique. Made of `a-z`, `A-Z`, `0-9` and `_ . -`. Waiting tasks are found by it, so think twice before you change it. | required |
| `run(data, context)` | The work. May be async. What it returns is the result. | required |
| `retries` | How often to try again after a failure. | `0` |
| `retryDelay` | The wait before the first retry. It doubles each time, up to an hour, and is cut by up to half at random. Only with `retries`. | `'5s'` |
| `timeout` | Time limit of one attempt, up to `'24d'`. | none |
| `once` | `true`: never start it a second time. See [Tasks can run twice](#tasks-can-run-twice). | `false` |
| `queue` | The queue it goes into. See [Queues and workers](#queues-and-workers). | `'default'` |

Durations are text such as `'500ms'`, `'30s'`, `'10m'`, `'1.5h'`, `'3d'`, or numbers in milliseconds. A number below 1000
is refused, because it is nearly always meant to be seconds.

`run` receives the data and:

| | |
|---|---|
| `id` | The id of the task. |
| `attempt` | `1`, after a failure `2`, and so on. |
| `previous` | What the step before it has returned. See [Several steps](#several-steps). |
| `signal` | `AbortSignal`, aborted on timeout and when `stop()` runs out of time. |
| `progress(value)` | Lets `status()` show how far it is. Call it as often as you like. It never throws, and never waits longer than five seconds for the broker. |
| `log` | The framework logger: `log.Debug`, `log.Info`, `log.Warn` and `log.Error`. |

**Data and results must be JSON.** With a `Date`, `bigint`, `Map`, `Buffer` or function in them the file does not
compile, and what the compiler cannot see is checked at run time. A task without data is added with `delay()`, not
`delay(null)`. Give a task the id of a record rather than the record: it may run much later.

**The options are those of the process that runs the task,** not of the one that has added it. So a new version also
changes how waiting tasks are done.

**Give every task a `timeout`.** One that hangs without it takes up its place for good. JavaScript cannot stop a
function from outside, so pass `signal` on, as above, or check it in loops. A task that ignores it has failed five
seconds after its time is up, but its function goes on.

## Adding tasks

```typescript
await sendMail.delay({ to, subject }); // now
await sendMail.applyAsync({ to, subject }, { countdown: '3d' });
await sendMail.applyAsync({ to, subject }, { eta: new Date('2027-01-01T09:00:00+09:00') });
await sendMail.applyAsync({ to, subject }, { id: `welcome-${user.id}` }); // only once
```

**With an `id` a task is added only once,** however many servers try. After that `applyAsync()` adds nothing and returns
the one that is there, also when it has already ended, for as long as its record is [kept](#results). An id is text of up
to 200 characters without line breaks. A task that is given none gets a random UUID.

**If the broker is away,** `delay()` rejects with a `BrokerError` after five seconds at the latest, and the task does not
turn up later. Only if the connection broke before the answer came does nobody know: then `maybeAdded` is `true`. Adding
the task again with the same id is safe in any case: `sendMail.applyAsync(data, { id: error.taskId })`.

**Add it after the commit.** The queue takes no part in a transaction of your database. A task that is added inside one
can run before the data is there, or although the transaction was rolled back.

## Results

```typescript
// src/app/tasks/makeReport.ts
import { defineTask } from '@expressjs-kusto/queue';
import { countOrders, daysOf } from '../lib/orders';

export default defineTask({
    name: 'report.make',
    timeout: '10m',
    async run({ month }: { month: string }, { progress, signal }) {
        const days = daysOf(month);
        let orders = 0;
        for (const [index, day] of days.entries()) {
            signal.throwIfAborted();
            orders += await countOrders(day);
            await progress(Math.round(((index + 1) / days.length) * 100));
        }
        return { month, orders };
    },
});
```

```typescript
// src/app/routes/reports/route.ts
import { ExpressRouter } from '@lib/http/routing/expressRouter';
import makeReport from '@app/tasks/makeReport';

const router = new ExpressRouter();

router.POST(async (req, res) => {
    const { id } = await makeReport.delay({ month: req.body.month });
    res.status(202).json({ id });
});

export default router.build();
```

```typescript
// src/app/routes/reports/[id]/route.ts
import { ExpressRouter } from '@lib/http/routing/expressRouter';
import makeReport from '@app/tasks/makeReport';

const router = new ExpressRouter();

// Whoever knows the id can read the result. Check here whether they may.
router.GET(async (req, res) => {
    const status = await makeReport.asyncResult(String(req.params.id)).status();
    // Without `error`: that is written for you, and can say more than a client should know.
    const answer = status && { state: status.state, progress: status.progress, result: status.result };
    res.status(status ? 200 : 404).json(answer);
});

export default router.build();
```

`delay()`, `applyAsync()` and `asyncResult(id)` all return an object with the `id` and these methods:

**`status()`** resolves to `null` if there is no such task, or no longer, and otherwise to:

```json
{
    "state": "success",
    "attempts": 1,
    "progress": 100,
    "result": { "month": "2026-12", "orders": 1204 },
    "error": null,
    "enqueuedAt": "2026-12-25T09:00:00.000Z",
    "startedAt": "2026-12-25T09:00:00.003Z",
    "finishedAt": "2026-12-25T09:00:04.215Z"
}
```

`progress` is what the task has last passed to `progress()`, or `0`.

| `state` | |
|---|---|
| `pending` | It waits for its turn, for its time, or for the steps before it. |
| `started` | It is running. |
| `retry` | It has failed and waits for the next attempt. `error` says why. |
| `success` | It has ended, and `result` is what it returned. |
| `failure` | It has failed for good. |

**`get({ timeout })`** waits for the result. It rejects with a `ResultError` if the task fails, does not exist or has not
ended in time. Do not call it in a task: once all places are taken by tasks that wait for others, nothing moves on.

**`revoke()`** removes a task that has not started, or that waits for its next attempt. It resolves to `false` if it is
too late.

**`forget()`** removes the record of a task that has ended, so that its `id` can be used again.

If the broker is away, these calls reject with a `BrokerError` after five seconds, and `get()` at the end of its
`timeout`.

Records are kept for an hour, and for 7 days if the task has failed. `queue({ keep: { completed: '1d', failed: '30d' } })`
changes that. After that they are gone for `status()` at once, and a process that works on the queue removes them within
a minute.

## When a task fails

- **It throws or rejects:** it is tried again as often as `retries` says. The log has a warning for each failed attempt
  and an error for the last one, with the causes, but never with the data. What goes well is only logged at the level
  `Debug`.
- **It knows better:** `throw new Retry({ countdown: '10m' })` chooses the wait before the next attempt, and
  `throw new NoRetry('there is no such address')` gives up at once.
- **It takes longer than `timeout`:** its `signal` is aborted, and the attempt has failed.
- **Its process dies:** another one starts it again within 45 seconds. A task that has taken its process with it four
  times is given up.
- **The broker is away when it ends:** the end is recorded as soon as the broker is back.
- **Nobody knows it:** during a deployment an old version can get a task that only the new one has. It is put back and
  waits for a version that knows it. After a day it is given up.

### Tasks can run twice

When a process dies in the middle of a task, nobody can tell how far it got. The same goes for:

- a process that has lost the broker for more than 30 seconds, or that a long computation has kept from answering for as
  long,
- a task that is still running when [`stop()`](#shutdown) runs out of time, even if it then returns.

The task is then run again from the beginning, because most work is better done twice than not at all. So write tasks in a
way that a second run does no harm: look first whether the invoice is already there, or give the other service a key that
it accepts only once. The `id` of the task is a good one, because it stays the same.

If that is not possible, use `once: true`. Such a task is never started a second time, and can have no `retries`. If its
process dies, or it has not ended when the server stops, it is marked as failed, and `error` says that it is unknown
whether it has ended. Then somebody has to look, and can let it run again in a [dashboard](#watching-the-queues).

## Several steps

```typescript
import { chain, chord, group } from '@expressjs-kusto/queue';

// One after the other. Each step finds the result of the one before it in `previous`.
await chain(download.s({ url }), resize.s({ width: 200 }), upload.s({ bucket })).delay();

// Side by side. The result is the list of all results.
const mails = await group(users.map((user) => sendMail.s({ to: user.email, subject }))).delay();
await mails.status(); // { state: 'pending', progress: { done: 37, failed: 1, total: 100 }, … }

// Side by side, and then a last step that finds the list of the results in `previous`.
await chord(pages.map((page) => render.s({ page })), merge.s({ name })).delay();
```

`s(data)` makes a step out of a task, and `delay()` adds all steps at once, or none of them.

- **A step fails** when its own `retries` are used up. The steps after it do not run and have failed too. Their `error`
  names the task that failed first, and why.
- **A group** waits until all have ended, and has failed if one of them has. `group.asyncResult(id)` finds it again.
- **A chord** fails at once, and its last step does not run. The others are still done, and until then `forget()` resolves
  to `false`.
- **`chain` and `chord` return their last task.** Its `revoke()` removes all steps, or none if one of them is running. For
  a single step `revoke()` and `forget()` throw an error.
- **Only the first step of a chain can be a group or a chord.** To split up in the middle, let a task do it:
  `await chord(…).delay()`.
- At most 500 steps can follow one another, and 10,000 can be added at once. PostgreSQL needs about a second to add 2,000
  and ten for 10,000, Redis half a second. For more, let a task add the next ones.

## Queues and workers

```typescript
export default queue({
    broker: process.env.QUEUE_BROKER,
    worker: process.env.QUEUE_WORKER,
    queues: {
        default: { concurrency: 10 },
        heavy: { concurrency: 1 },
        partner: { rateLimit: { max: 100, per: '1m' } },
    },
    tasks: [sendMail, makeReport, syncPartner],
});
```

| Option | | Default |
|---|---|---|
| `tasks` | The tasks. | required |
| `broker` | See [above](#3-say-where-the-tasks-are-kept). | memory, but not in production |
| `worker` | The queues that this process works on: `'heavy'`, `'default,heavy'`, or `'off'` for none. Not with tasks in memory. | all |
| `queues` | Name and settings of each queue. `default` is always there. | |
| `queues.*.concurrency` | How many of its tasks one process does at a time. | `5` |
| `queues.*.rateLimit` | At most `max` starts in the time `per`, by all processes together. | none |
| `keep` | How long records are kept: `{ completed, failed }`. | `'1h'` and `'7d'` |
| `namespace` | Goes in front of the queue names, for services or stages that share a broker. | none |

A queue of their own keeps slow tasks from holding up the quick ones. Before you rename a queue or take it away, wait
until it is empty: nobody works on what is left in it.

**Web servers and workers can be separate processes.** They run the same build:

```bash
QUEUE_WORKER=off node dist/server.js                # adds tasks, and works on none
QUEUE_WORKER=heavy PORT=3001 node dist/server.js    # works on the queue "heavy"
```

A worker is an ordinary server too: it needs a port, answers `/healthz`, and runs the other extensions. Start as many as
you like. If `QUEUE_WORKER` is not set, every server does everything, and its requests and tasks share one event loop.
Heavy computation belongs in a worker.

## Periodic tasks

[`@expressjs-kusto/schedule`](https://github.com/taxi-tabby/express.js-kusto-ext-schedule) is what `celery beat` is for
Celery. Let its job add a task, with the scheduled time as the id. Then the task is added only once, although every
server runs the job:

```typescript
// src/app/jobs/dailyReport.ts
import { defineJob } from '@expressjs-kusto/schedule';
import startReport from '../tasks/startReport';

export default defineJob({
    name: 'daily-report',
    cron: '0 3 * * *',
    timeout: '1m',
    async run({ scheduledAt }) {
        const time = scheduledAt.toISOString();
        await startReport.applyAsync({ time }, { id: time });
    },
});
```

A `chain`, `group` or `chord` cannot be given an id. Let one task with an id add it. As it is a `once` task, the steps
are not added a second time either:

```typescript
// src/app/tasks/startReport.ts
import { chord, defineTask } from '@expressjs-kusto/queue';
import mergePages from './mergePages';
import renderPage from './renderPage';

export default defineTask({
    name: 'report.start',
    once: true,
    async run({ time }: { time: string }) {
        const pages = [1, 2, 3];
        await chord(pages.map((page) => renderPage.s({ time, page })), mergePages.s({ time })).delay();
    },
});
```

## Watching the queues

The default export of the activation file says how much there is to do:

```typescript
import tasks from '@app/extensions/queue';

await tasks.status(); // { default: { waiting: 12, active: 5, delayed: 3, failed: 1 }, heavy: { … } }
```

[bull-board](https://github.com/felixmosh/bull-board) shows the tasks themselves:

```bash
npm install @bull-board/api @bull-board/express
```

```typescript
// src/app/routes/admin/queues/route.ts
import { createBullBoard } from '@bull-board/api';
import { BullMQAdapter } from '@bull-board/api/bullMQAdapter';
import { ExpressAdapter } from '@bull-board/express';
import type { RequestHandler } from 'express';
import { ExpressRouter } from '@lib/http/routing/expressRouter';
import tasks from '@app/extensions/queue';

const adapter = new ExpressAdapter().setBasePath('/admin/queues');
const board = createBullBoard({ queues: [], serverAdapter: adapter });

const connect: RequestHandler = (_req, _res, next) => {
    tasks.queues().then((queues) => {
        board.setQueues(queues.map((queue) => new BullMQAdapter(queue)));
        next();
    }, next);
};

const router = new ExpressRouter();

// Protect this route: whoever reaches it can read the data of all tasks, and delete them.
router.USE([connect, adapter.getRouter()]);

export default router.build();
```

A task that has failed can be tried again there. For a step that comes too late for the steps after it, which have failed
as well: add the chain again instead.

`tasks.queues()` returns the [queues of BullMQ](https://docs.bullmq.io/guide/queues), for this and other tools. There are
none when the tasks are in memory. A task that is added there, and not by `delay()`, runs too, but `asyncResult()` does
not find it.

## Shutdown

`tasks.stop()` takes no more tasks and waits for the running ones. It resolves to `true` if all of them have ended in
time. After the grace it aborts their `signal` and gives them one more second to break off. Then they go back to the front
of the queue, for another process, and the attempt does not count. That goes for a task that returns in this second too,
because nobody can tell whether it has finished its work or broken it off.

The grace is `SHUTDOWN_DRAIN_MS`, or 25 seconds, the same as for `app.drain()`, and the two wait at the same time.
`tasks.stop('5s')` gives another one. Up to 13 seconds can
follow it with `app.shutdown()`, for the extensions, the database and the logs. Keep the sum below what your platform
allows between SIGTERM and SIGKILL: Kubernetes waits 30 seconds, so `SHUTDOWN_DRAIN_MS=15000` fits, but `docker stop`
only 10. If the broker is away, `stop()` takes up to three seconds longer
than the grace.

Tasks can still be added after `stop()`, by the requests that `app.drain()` waits for. `tasks.start()` goes on with the
work.

<a id="with-other-extensions"></a>

### Older versions

Core 0.6 and earlier installs no signal handlers and has no `app.shutdown()`, and version 0.1.0 of this extension does
not take part in it. With either of them, let this function handle the signals in `src/index.ts`, and no other. Add this to the end of `src/index.ts`. It also
waits for the jobs of [`@expressjs-kusto/schedule`](https://github.com/taxi-tabby/express.js-kusto-ext-schedule) and the
clients of [`@expressjs-kusto/socket`](https://github.com/taxi-tabby/express.js-kusto-ext-socket). Leave out what you do not
use, and have only one such function: if there are two, the faster one ends the process while the other still waits.

```typescript
async function shutdown(): Promise<void> {
    // Imported here and not at the top, so that `.env` has been loaded before the files are evaluated.
    const { default: tasks } = await import('./app/extensions/queue');
    const { default: jobs } = await import('./app/extensions/schedule');
    const { default: sockets } = await import('./app/extensions/socket');
    const wait = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
    await Promise.all([tasks.stop(), jobs.stop(), app.drain()]);
    while (sockets.clientCount > 0) await wait(100);
    await wait(1000); // for async `close` handlers that still need the database
    await app.stop();
    process.exit(0);
}
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);
```

## Brokers

Take the one you already have. If you have neither, PostgreSQL is one server less to run when your app uses it anyway.
Redis does more tasks per second.

### Redis

- **Set `maxmemory-policy` to `noeviction`.** With any other, a full Redis drops tasks without a word, so do not share one
  with a cache. The extension warns about it at the start.
- **Turn on persistence,** for example `appendonly yes`. Without it tasks are gone when Redis restarts.
- A process that only adds tasks has one connection. One that works has two, and one more for each queue.
- Redis Cluster is not supported.

### PostgreSQL

- The tables are made at the first start, in a schema of their own called `bullmq`. For that the user needs the right to
  create it (`GRANT CREATE ON DATABASE`). If it is already there, the right to use the tables in it is enough.
- A process has up to four connections, and one more for each queue it works on. At the start it needs one more for a
  moment.
- PgBouncer in transaction mode does not work, because workers wait for notifications. An address with `pgbouncer=true` is
  refused: give the direct one.

## Testing

Without `QUEUE_BROKER` the tasks are in memory, so tests need no server:

```typescript
import tasks from '@app/extensions/queue';
import sendMail from '@app/tasks/sendMail';

beforeAll(() => tasks.start());
afterAll(() => tasks.stop(0));

test('sends the mail', async () => {
    const result = await sendMail.delay({ to: 'ada@example.com', subject: 'Hello' });
    await result.get({ timeout: '5s' });
    // … look whether it has arrived
});
```

## Coming from Celery

| Celery | Here |
|---|---|
| `@app.task` | `defineTask({ name, run })` |
| `task.delay(…)` | `task.delay(data)`, with one object instead of arguments |
| `apply_async(countdown=, eta=, task_id=)` | `applyAsync(data, { countdown, eta, id })` |
| `autoretry_for`, `max_retries`, `retry_backoff`, `retry_jitter` | `retries`, `retryDelay` |
| `raise self.retry(countdown=600)` | `throw new Retry({ countdown: '10m' })` |
| `dont_autoretry_for` | `throw new NoRetry('…')` |
| `acks_late=True`, `reject_on_worker_lost=True` | what every task does |
| `acks_late=False`, the default | `once: true` |
| `soft_time_limit` | `timeout` |
| `time_limit` | none: a function cannot be stopped from outside |
| `AsyncResult(id)`: `.state`, `.get(timeout=)`, `.revoke()`, `.forget()` | `task.asyncResult(id)`: `status()`, `get({ timeout })`, `revoke()`, `forget()` |
| `update_state(meta=…)` | `progress(value)` |
| `chain`, `group`, `chord`, `.s()` | the same, but the result of the step before is `previous`, not the first argument |
| `task_routes`, `-Q`, `-c` | `queue`, `QUEUE_WORKER`, `concurrency` |
| `rate_limit`, for each worker | `rateLimit`, for all of them together |
| `celery beat` | [`@expressjs-kusto/schedule`](#periodic-tasks) |
| Flower | [bull-board](#watching-the-queues) |

This is the style of Celery, not its protocol: Python workers cannot take these tasks.

## Limits

- There are no priorities (use a queue of its own), and waiting tasks do not expire.
- A running task cannot be cancelled, nor can a group once one of its tasks has started.
- There can be one queue activation file. The framework ignores a second extension of the same name.
- The work follows servers made by `app.listen`, as the framework does. If you serve the app in another way, e.g.
  `https.createServer(options, app.express)`, call `tasks.start()` and `tasks.stop()` yourself.

## Development

```bash
npm test
npm run typecheck
npm run build
```

Without `REDIS_URL` and `POSTGRES_URL` the tests run in memory only.

## Related

- [Express.js-Kusto](https://github.com/taxi-tabby/express.js-kusto): the framework
- [@expressjs-kusto/schedule](https://github.com/taxi-tabby/express.js-kusto-ext-schedule): scheduled jobs
- [@expressjs-kusto/socket](https://github.com/taxi-tabby/express.js-kusto-ext-socket): WebSocket routes

## License

MIT
