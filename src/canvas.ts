import { randomUUID } from 'crypto';
import { App } from './app';
import type { NewJob } from './brokers/broker';
import { QueueTask } from './defineTask';
import { Result } from './result';
import { GROUP } from './runner';
import { briefly } from './thrown';
import type { Signature, TaskResult } from './types';

/** All steps are added at once, one inside the other. A thousand is about as much as BullMQ can take. */
const MAX_LENGTH = 500;
/** PostgreSQL needs a second for 2,000 of them and ten for 10,000. */
const MAX_COUNT = 10_000;

/**
 * A task with its data, and what has to end before it. So the last step is the root: its result is the one
 * that counts, and a broker lets it wait for the others. Never changes, so it can be used many times.
 */
export class Step<R = unknown> implements Signature<R> {
    /** How many steps follow one another, and how many there are. */
    private readonly length: number;
    private readonly count: number;

    constructor(
        /** `null`: the end of a group, which collects the results. */
        readonly task: QueueTask | null,
        readonly data: unknown,
        /** One step, whose result it gets, or many, whose results it gets as a list. */
        readonly before?: Step | readonly Step[],
    ) {
        const steps = listOf(this);
        this.length = steps.reduce((most, { length }) => Math.max(most, length), 0) + 1;
        this.count = steps.reduce((sum, { count }) => sum + count, task ? 1 : 0);
        if (this.length > MAX_LENGTH) throw new TypeError(`[queue] at most ${MAX_LENGTH} steps can follow one another, got ${this.length}`);
        if (this.count > MAX_COUNT) throw new TypeError(`[queue] at most ${MAX_COUNT} steps can be added at once, got more: let a task add the next ones`);
    }

    async delay(): Promise<TaskResult<R>> {
        const app = appOf(this);
        const id = this.task ? randomUUID() : app.groupId(queueOf(this, app));
        return app.add<R>(toJob(this, id, app));
    }

    /** The same steps, but the first of them runs after `before`. `undefined` if there is no single first one. */
    after(before: Step | readonly Step[]): Step<R> | undefined {
        if (this.before instanceof Step) {
            const first = this.before.after(before);
            return first && new Step(this.task, this.data, first);
        }
        return this.before ? undefined : new Step(this.task, this.data, before);
    }
}

/**
 * Steps that run one after another. Each one finds the result of the one before in `ctx.previous`.
 * `delay()` returns the last task. If a step fails, the ones after it do not run, and have failed too.
 */
export function chain<R>(...steps: [...Signature[], Signature<R>]): Signature<R>;
/** The same with `...steps` of a list, whose last one is not known to the compiler. */
export function chain(...steps: Signature[]): Signature;
export function chain(...steps: Signature[]): Signature {
    const [first, ...rest] = steps.map((step, index) => readStep('chain', `step ${index + 1}`, step));
    if (!first) throw new TypeError('[queue] chain: needs at least one step');
    return rest.reduce((before, step) => {
        const both = step.after(before);
        if (both) return both;
        throw new TypeError(
            '[queue] chain: only its first step can be a group or a chord, because a task can wait for others but not start several. ' +
                'To split up in the middle, call delay() of the group or the chord inside a task',
        );
    }, first);
}

/**
 * Steps that run side by side, as far as `concurrency` allows. `delay()` returns the group as a whole: its result is
 * the list of all results, its progress `{ done, failed, total }`. It ends when all have ended, and fails if one has failed.
 */
export function group<S extends Signature<any>[] | []>(steps: S): Signature<Results<S>> {
    return new Step<Results<S>>(null, null, readSteps('group', steps));
}

/** Find a group by its id again, e.g. in another request. */
group.asyncResult = <R = unknown>(id: string): TaskResult<R[]> => {
    let app: App | undefined;
    return new Result<R[]>(async () => (app ??= await App.having(id)), GROUP, id);
};

/** Steps that run side by side, and then a last one that finds the list of their results in `ctx.previous`. It fails as soon as one of them has failed. */
export function chord<R>(steps: Signature[], last: Signature<R>): Signature<R> {
    const before = readSteps('chord', steps);
    // Nothing runs before a last step with an empty list. The end of an empty group returns one.
    const both = readStep('chord', 'the last step', last).after(before.length > 0 ? before : new Step(null, null, []));
    if (both) return both;
    throw new TypeError('[queue] chord: its last step cannot be a group or a chord');
}

type Results<S extends Signature<any>[]> = { [I in keyof S]: S[I] extends Signature<infer R> ? R : never };

function readSteps(where: string, steps: unknown): Step[] {
    if (!Array.isArray(steps)) throw new TypeError(`[queue] ${where}: needs a list of steps, got ${briefly(steps)}`);
    return steps.map((step, index) => readStep(where, `step ${index + 1}`, step));
}

function readStep(where: string, which: string, step: unknown): Step<any> {
    if (step instanceof Step) return step;
    const got = step instanceof QueueTask ? `the task "${step.name}" itself (write .s(data))` : briefly(step);
    throw new TypeError(`[queue] ${where}: ${which} must be made by .s(), chain(), group() or chord(), got ${got}`);
}

const listOf = ({ before }: Step): readonly Step[] => (before instanceof Step ? [before] : (before ?? []));

function tasksOf(step: Step): QueueTask[] {
    return [...(step.task ? [step.task] : []), ...listOf(step).flatMap(tasksOf)];
}

function appOf(step: Step): App {
    const [first, ...others] = tasksOf(step);
    if (!first) return App.latest(); // an empty group
    const app = first.boundApp();
    const stranger = others.find((task) => task.boundApp() !== app);
    if (!stranger) return app;
    throw new Error(`[queue] the tasks "${stranger.name}" and "${first.name}" are not in the same queue()`);
}

/** The end of a group runs in the queue of its first task. */
function queueOf(step: Step, app: App): string {
    if (step.task) return app.queueOf(step.task.name)!;
    const [first] = listOf(step);
    return first ? queueOf(first, app) : 'default';
}

function toJob(step: Step, id: string, app: App): NewJob {
    const { task, data, before } = step;
    return {
        queue: queueOf(step, app),
        name: task ? task.name : GROUP,
        id,
        data,
        delayMs: 0,
        mayExist: false,
        before: before instanceof Step ? [toJob(before, idBefore(id), app)] : (before ?? []).map((one, index) => toJob(one, `${id}.${index}`, app)),
        gathers: task === null,
    };
}

/** `x.p1`, `x.p2`, … against the direction of the chain. Counted, or the ids of a long one would be endless. */
function idBefore(id: string): string {
    const [, start, count] = /^(.+)\.p(\d+)$/.exec(id) ?? [undefined, id, '0'];
    return `${start}.p${Number(count) + 1}`;
}
