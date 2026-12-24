import type { BrokerSettings } from '../definition';

/*
 * Loaded on first use: `kusto extensions build` imports the activation file without connecting, a memory
 * broker needs none of them, and only one of `ioredis` and `pg` has to be installed.
 */
export const loadBullMQ = (): typeof import('bullmq') => require('bullmq');
export const loadRedis = (): typeof import('ioredis') => require('ioredis');
export const loadPg = (): typeof import('pg') => require('pg');

/** Throws if the package for this kind of broker is not installed. */
export function checkDriver(kind: BrokerSettings['kind']): void {
    if (kind === 'memory') return;
    const [name, product, load] = kind === 'redis' ? ['ioredis', 'Redis', loadRedis] : ['pg', 'PostgreSQL', loadPg];
    try {
        load();
    } catch (error) {
        const { code, message } = error as NodeJS.ErrnoException;
        if (code !== 'MODULE_NOT_FOUND' || !message.includes(`'${name}'`)) throw error;
        throw new Error(`broker is a ${product} address, but the package '${name}' is not installed: npm install ${name}`);
    }
}
