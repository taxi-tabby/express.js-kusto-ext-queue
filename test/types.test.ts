import path from 'path';
import ts from 'typescript';

const API = ['defineTask', 'queue', 'Retry'];

/** What the compiler says about each piece of code. All of them are checked in one go, which takes seconds. */
function compile(cases: Record<string, string>): Record<string, string> {
    const file = (name: string) => path.join(__dirname, `case ${name}.ts`).replace(/\\/g, '/');
    const sources = new Map(
        Object.entries(cases).map(([name, code]) => [
            file(name),
            `import { ${API.filter((word) => new RegExp(`\\b${word}\\(|new ${word}`).test(code))} } from '../src';\nexport async function example() {\n${code}\n}\n`,
        ]),
    );
    const options: ts.CompilerOptions = { ...config().options, noEmit: true, rootDir: undefined };
    const host = ts.createCompilerHost(options);
    const { getSourceFile, fileExists, readFile } = host;
    host.fileExists = (name) => sources.has(name) || fileExists(name);
    host.readFile = (name) => sources.get(name) ?? readFile(name);
    host.getSourceFile = (name, target, ...rest) => {
        const text = sources.get(name);
        return text === undefined ? getSourceFile(name, target, ...rest) : ts.createSourceFile(name, text, target);
    };
    const program = ts.createProgram([...sources.keys()], options, host);
    return Object.fromEntries(
        Object.keys(cases).map((name) => {
            const found = ts.getPreEmitDiagnostics(program, program.getSourceFile(file(name)));
            return [name, found.map(({ messageText }) => ts.flattenDiagnosticMessageText(messageText, '\n')).join('\n')];
        }),
    );
}

function config(): ts.ParsedCommandLine {
    const root = path.join(__dirname, '..');
    const { config: json } = ts.readConfigFile(path.join(root, 'tsconfig.json'), ts.sys.readFile);
    return ts.parseJsonConfigFileContent(json, ts.sys, root);
}

const GOOD = {
    'data and result': `
        const send = defineTask({ name: 'a', async run({ to }: { to: string }) { return { sent: to.length }; } });
        const result = await send.delay({ to: 'x' });
        const value: { sent: number } = await result.get({ timeout: '10s' });
        const status = await send.asyncResult('id').status();
        const sent: number | undefined = status?.result?.sent;`,
    'no data': `
        const tick = defineTask({ name: 'a', run() {} });
        await tick.delay();
        await tick.applyAsync(undefined, { countdown: '3d' });
        tick.s();`,
    'optional data': `await defineTask({ name: 'a', run(data?: { day: string }) { return data?.day ?? null; } }).delay();`,
    'everything JSON can hold': `
        interface Address { city: string; lines?: readonly string[] }
        type Data = { a: Address; list: Address[]; counts: Record<string, number>; kind: 'x' | 'y' | null; any: unknown; pair: [number, string] };
        const task = defineTask({ name: 'a', run: (data: Data): Data => data });
        const back: Data = await (await task.delay({} as Data)).get({ timeout: 5000 });`,
    'any and unknown': `
        await defineTask({ name: 'a', run: (data: any) => data }).delay(1);
        await defineTask({ name: 'b', run: (data: unknown): unknown => data }).delay(1);`,
    'the context': `
        defineTask({ name: 'a', retries: 2, retryDelay: '1m', timeout: 5000, async run(_data, { id, attempt, previous, signal, progress, log }) {
            await progress({ done: attempt }); log.Info(id); await fetch('http://localhost', { signal });
            if (previous === null) throw new Retry({ countdown: '10m', cause: previous });
        } });`,
    'an unset variable for broker and worker': `
        queue({ tasks: [defineTask({ name: 'a', run: (n: number) => n })], broker: process.env.QUEUE_BROKER, worker: process.env.QUEUE_WORKER });`,
};

const BAD: Record<string, [code: string, message: RegExp]> = {
    'a Date in the data': [`defineTask({ name: 'a', run(data: { when: Date }) {} });`, /data of a task .*JSON/],
    'a Date deep in the data': [`defineTask({ name: 'a', run(data: { list: { when: Date | null }[] }) {} });`, /data of a task .*JSON/],
    'a bigint in the data': [`defineTask({ name: 'a', run(data: { id: bigint }) {} });`, /data of a task .*JSON/],
    'a Map in the data': [`defineTask({ name: 'a', run(data: Map<string, string>) {} });`, /data of a task .*JSON/],
    'a Buffer in the result': [`defineTask({ name: 'a', async run() { return { file: Buffer.from('x') }; } });`, /result of a task .*JSON/],
    'a Date in the result': [`defineTask({ name: 'a', run: () => new Date() });`, /result of a task .*JSON/],
    'data of the wrong shape': [`await defineTask({ name: 'a', run(data: { to: string }) {} }).delay({ to: 1 });`, /number.*not assignable to type 'string'/],
    'data left out': [`await defineTask({ name: 'a', run(data: { to: string }) {} }).delay();`, /Expected 1 arguments, but got 0/],
    'a duration without a unit': [`defineTask({ name: 'a', timeout: '30 seconds', run() {} });`, /'"30 seconds"' is not assignable/],
    'get without a timeout': [`await (await defineTask({ name: 'a', run() {} }).delay()).get();`, /Expected 1 arguments/],
    'an unknown option': [`defineTask({ name: 'a', retry: 3, run() {} });`, /'retry' does not exist/],
};

const said = compile({ ...GOOD, ...Object.fromEntries(Object.entries(BAD).map(([name, [code]]) => [name, code])) });

test.each(Object.keys(GOOD))('compiles: %s', (name) => {
    expect(said[name]).toBe('');
});

test.each(Object.entries(BAD))('does not compile: %s', (name, [, message]) => {
    expect(said[name]).toMatch(message);
});
