import { Log } from '../src/log';

describe('the log', () => {
    let written: string[];
    beforeEach(() => {
        written = [];
        for (const name of ['debug', 'info', 'warn', 'error'] as const) {
            jest.spyOn(console, name).mockImplementation((...args: unknown[]) => void written.push(`${name}: ${args[0]}`));
        }
    });
    afterEach(() => jest.restoreAllMocks());

    test('is the console until the framework hands over its logger, but without the lines for debugging', () => {
        const log = new Log();
        for (const level of ['Debug', 'Info', 'Warn', 'Error'] as const) log.write(level, 'hello');
        expect(written).toEqual(['info: [queue] hello', 'warn: [queue] hello', 'error: [queue] hello']);
    });

    test('is the console again when that logger throws', () => {
        const log = new Log();
        const broken = () => {
            throw new Error('no space left on device');
        };
        log.target = { Debug: broken, Info: broken, Warn: broken, Error: broken };
        for (const level of ['Debug', 'Info', 'Warn', 'Error'] as const) log.write(level, 'hello', new Error('why'));
        expect(written).toEqual(['info: [queue] hello', 'warn: [queue] hello', 'error: [queue] hello']);
        for (const name of ['info', 'warn', 'error'] as const) jest.spyOn(console, name).mockImplementation(broken);
        expect(() => log.write('Error', 'hello')).not.toThrow();
    });
});
