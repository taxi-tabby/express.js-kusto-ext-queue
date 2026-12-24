import { randomUUID } from 'crypto';
import type { Broker, NewJob, Working } from './brokers/broker';
import { BullBroker } from './brokers/bullmq';
import { MemoryBroker } from './brokers/memory';
import { resolveEnvironment } from './definition';
import type { Settings } from './definition';
import { idProblem } from './defineTask';
import { Log } from './log';
import { Result } from './result';
import { GROUP, Runner } from './runner';
import { TIMING } from './timing';
import type { QueueCounts, QueueOptions, TaskStatus } from './types';
import { within } from './wait';

/** What `queue()` has made of its options: connects the tasks, the broker and the runner. */
export class App {
    private static latest: App | undefined;
    readonly log = new Log();
    private opened: { broker: Broker; workOn: string[] } | undefined;
    private worker: { runner: Runner; working: Working } | undefined;

    constructor(
        private readonly options: QueueOptions,
        private readonly settings: Settings,
    ) {
        App.latest = this;
    }

    /** For what does not name a task: the id of a group, or an empty one. */
    static current(): App {
        if (App.latest) return App.latest;
        throw new Error('[queue] there is no queue({ tasks: […] }) yet: call it in src/app/extensions/queue.ts');
    }

    /** Throws if the broker or the worker is not valid. Until then nothing depends on where it runs. */
    open(): { broker: Broker; workOn: string[] } {
        if (this.opened) return this.opened;
        const { settings, log } = this;
        const { broker, workOn, warning } = resolveEnvironment(this.options, settings);
        if (warning) log.write('Warn', warning);
        const opened = broker.kind === 'memory' ? new MemoryBroker(settings, log) : new BullBroker(broker, settings, workOn.length, log);
        return (this.opened = { broker: opened, workOn });
    }

    queueOf(task: string): string | undefined {
        return this.settings.tasks.get(task)?.queue;
    }

    /** It begins with the queue, because nothing else says where to find a group. */
    groupId(queue: string): string {
        return `${queue}.${randomUUID()}`;
    }

    async add<R>(job: NewJob): Promise<Result<R>> {
        await this.open().broker.add(job);
        return new Result<R>(() => this, job.name, job.id);
    }

    async find<R>(name: string, id: string): Promise<TaskStatus<R> | null> {
        const ref = this.locate(name, id);
        return ref ? ((await this.open().broker.find(ref)) as TaskStatus<R> | null) : null;
    }

    async remove(name: string, id: string, which: 'waiting' | 'ended'): Promise<boolean> {
        const ref = this.locate(name, id);
        return ref ? this.open().broker.remove(ref, which) : false;
    }

    async status(): Promise<Record<string, QueueCounts>> {
        const { broker } = this.open();
        const names = [...this.settings.queues.keys()];
        const counts = await Promise.all(names.map((name) => broker.counts(name)));
        return Object.fromEntries(names.map((name, index) => [name, counts[index]]));
    }

    queues() {
        return this.open().broker.queues();
    }

    start(): void {
        if (this.worker) return;
        const { broker, workOn } = this.open();
        broker.connect();
        const runner = new Runner(this.settings.tasks, this.log);
        this.worker = { runner, working: broker.work(workOn, (job) => runner.run(job)) };
    }

    async stop(graceMs = 25_000): Promise<boolean> {
        const { worker } = this;
        if (!worker) return true;
        this.worker = undefined;
        const { runner, working } = worker;
        working.halt();
        runner.takeNoMore();
        const idle = working.idle().then(() => true);
        const ended = (await within(graceMs, idle)) ?? false;
        if (!ended) {
            runner.abort('the server is stopping');
            if (!(await within(TIMING.stopGraceMs, idle))) runner.giveUp();
        }
        await working.close();
        return ended;
    }

    /** `undefined` if there cannot be such a task. Ids come from URLs. */
    private locate(name: string, id: string) {
        if (idProblem(id)) return undefined;
        const queue = name === GROUP ? /^([^.]+)\./.exec(id)?.[1] : this.queueOf(name);
        return queue !== undefined && this.settings.queues.has(queue) ? { queue, name, id } : undefined;
    }
}
