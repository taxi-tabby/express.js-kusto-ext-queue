import { randomUUID } from 'crypto';
import type { Broker, NewJob } from './brokers/broker';
import { BullBroker } from './brokers/bullmq';
import { MemoryBroker } from './brokers/memory';
import { resolveEnvironment } from './definition';
import type { Settings } from './definition';
import { idProblem } from './defineTask';
import { readDuration } from './duration';
import { Log } from './log';
import { Result } from './result';
import { GROUP } from './runner';
import { Shift } from './shift';
import { toError } from './thrown';
import type { Duration, QueueCounts, QueueOptions, TaskStatus } from './types';

/** The grace of `Core.drain()`, read by the same rule: a typo must not mean "no grace at all". */
function defaultGraceMs(): number {
    const raw = process.env.SHUTDOWN_DRAIN_MS?.trim();
    const ms = Number(raw);
    return raw && Number.isInteger(ms) && ms >= 0 ? ms : 25_000;
}

/** What `queue()` has made of its options: connects the tasks, the broker and the runner. */
export class App {
    /** Every `queue()` of this process, the latest first. */
    private static readonly all: App[] = [];
    readonly log = new Log();
    private opened: { broker: Broker; workOn: string[] } | undefined;
    private shift: Shift | undefined;
    /** These take no more tasks, but some of theirs are still running. */
    private readonly ending = new Set<Shift>();
    private stopping: Promise<boolean> | undefined;

    constructor(
        private readonly options: QueueOptions,
        private readonly settings: Settings,
    ) {
        App.all.unshift(this);
    }

    /** For an empty group, which names no task. */
    static latest(): App {
        if (App.all.length > 0) return App.all[0];
        throw new Error('[queue] there is no queue({ tasks: […] }) yet: call it in src/app/extensions/queue.ts');
    }

    /** Which one has a group? Its id does not say that, so all of them are asked at once, because the broker of one can be away. */
    static async having(group: string): Promise<App> {
        if (App.all.length < 2) return App.latest();
        const failures: unknown[] = [];
        const asked = App.all.map(async (app) => {
            const found = await app.find(GROUP, group).catch((error) => void failures.push(error));
            return found ? app : Promise.reject(new Error());
        });
        return Promise.any(asked).catch(() => {
            if (failures.length > 0) throw failures[0];
            return App.latest();
        });
    }

    /** Throws if the broker or the worker is not valid. Until then nothing depends on where it runs. */
    open(): { broker: Broker; workOn: string[] } {
        if (this.opened) return this.opened;
        const { settings, log } = this;
        const { broker, workOn, warning } = resolveEnvironment(this.options, settings);
        if (warning) log.write('Warn', warning);
        const opened = broker.kind === 'memory' ? new MemoryBroker(settings, log) : new BullBroker(broker, settings, log);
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
        if (this.shift) return;
        const { broker, workOn } = this.open();
        this.stopping = undefined;
        this.log.write('Info', workOn.length > 0 ? `works on ${workOn.join(', ')}` : 'adds tasks and works on none');
        this.shift = new Shift(broker, workOn, this.settings.tasks, this.log);
    }

    /** Take no more tasks, because the server is closing. */
    halt(): void {
        const { shift } = this;
        if (!shift) return;
        this.shift = undefined;
        this.ending.add(shift);
        shift
            .halt()
            .catch((error) => this.log.write('Error', 'could not stop working', toError(error)))
            .finally(() => this.ending.delete(shift));
        if (this.open().workOn.length === 0) return;
        const { length } = shift.running;
        const running = shift.running.slice(0, 10).join(', ') + (length > 10 ? ` and ${length - 10} more` : '');
        this.log.write('Info', `takes no more tasks${running && `, still running: ${running}`}`);
    }

    /**
     * Every call until the next `start()` gets the same answer, but a later one can shorten the time.
     * Tasks can be added until `drained`, so what is left is counted after it.
     */
    stop(grace?: Duration, drained?: Promise<unknown>): Promise<boolean> {
        this.halt();
        const ended = this.end(this.readGrace(grace));
        return (this.stopping ??= ended.finally(() => drained).finally(() => this.opened?.broker.stopped()));
    }

    /** Never throws, because then nothing would stop. */
    private readGrace(grace: Duration | undefined): number {
        if (typeof grace === 'number' && grace >= 0) return grace;
        const usual = defaultGraceMs();
        if (grace === undefined) return usual;
        try {
            return readDuration('its grace', grace, '5s', 0);
        } catch (error) {
            this.log.write('Warn', `stop() waits for ${usual}ms: ${(error as Error).message}`);
            return usual;
        }
    }

    private async end(graceMs: number): Promise<boolean> {
        const shifts = [...this.ending];
        const ended = await Promise.all(shifts.map((shift) => shift.end(graceMs)));
        for (const shift of shifts) this.ending.delete(shift);
        return ended.every(Boolean);
    }

    /** `undefined` if there cannot be such a task. Ids come from URLs. */
    private locate(name: string, id: string) {
        if (idProblem(id)) return undefined;
        const queue = name === GROUP ? /^([^.]+)\./.exec(id)?.[1] : this.queueOf(name);
        return queue !== undefined && this.settings.queues.has(queue) ? { queue, name, id } : undefined;
    }
}
