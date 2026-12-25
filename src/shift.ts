import type { Broker, Working } from './brokers/broker';
import type { Settings } from './definition';
import type { Log } from './log';
import { Runner } from './runner';
import { TIMING } from './timing';
import { within } from './wait';

/** Works on tasks from `start()` until the last of them has ended. A server that listens again gets a new one. */
export class Shift {
    private readonly runner: Runner;
    private readonly working: Working;
    private idle: Promise<true> | undefined;
    private aborted = false;
    /** Resolves when the time of one call is up, so that the others do not go on waiting. */
    private readonly timeIsUp: Promise<false>;
    private sayTimeIsUp!: (answer: false) => void;
    private closing: Promise<void> | undefined;

    constructor(broker: Broker, queues: string[], tasks: Settings['tasks'], log: Log) {
        this.timeIsUp = new Promise((resolve) => (this.sayTimeIsUp = resolve));
        this.runner = new Runner(tasks, log);
        this.working = broker.work(queues, (job) => this.runner.run(job));
    }

    /** What has not ended, for the log. */
    get running(): string[] {
        return this.runner.running;
    }

    /** Take no more tasks. Resolves when those that are running have ended, however long that takes. */
    async halt(): Promise<void> {
        await this.becomeIdle();
        await this.close();
    }

    /**
     * `true` if everything has ended by itself. Never takes much longer than `graceMs`, even without a broker.
     * Another call can shorten the time.
     */
    async end(graceMs: number): Promise<boolean> {
        const idle = this.becomeIdle();
        if (!(await within(graceMs, Promise.race([idle, this.timeIsUp])))) {
            this.aborted = true;
            this.sayTimeIsUp(false);
            this.runner.abort('the server is stopping');
            if (!(await within(TIMING.stopGraceMs, idle))) this.runner.giveUp();
        }
        await this.close();
        return !this.aborted;
    }

    private becomeIdle(): Promise<true> {
        if (this.idle) return this.idle;
        this.working.halt();
        this.runner.takeNoMore();
        return (this.idle = this.working.idle().then(() => true));
    }

    private close(): Promise<void> {
        return (this.closing ??= this.working.close());
    }
}
