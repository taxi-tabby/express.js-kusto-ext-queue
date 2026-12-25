import { once } from 'events';
import { Health } from '../../src/brokers/link';
import { RedisLink } from '../../src/brokers/redis';
import { Log } from '../../src/log';
import { connections } from '../contract/connections';
import { on } from '../support/brokers';

on('redis', connections);

/** What only concerns Redis. */
on('redis', ({ url }) => {
    const timers = () => process.getActiveResourcesInfo().filter((name) => name === 'Timeout').length;

    // When a worker stops, BullMQ opens the connection on which it has waited again, and can close it in the same moment.
    test('a connection that is closed while it is being opened again leaves nothing running', async () => {
        const log = new Log();
        const link = new RedisLink({ kind: 'redis', url, label: 'Redis' }, new Health('Redis', log), log, () => false);
        const { connection } = link.openWorking().options;
        await connection.ping();
        connection.disconnect();
        await once(connection, 'end');
        const before = timers();
        connection.connect().catch(() => undefined);
        connection.disconnect();
        expect(timers()).toBe(before);
    });
});
