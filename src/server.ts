import type { Express } from 'express';
import type { Server } from 'http';

/**
 * Work while a server of `app` is listening. The framework has no hook for either end, but it listens
 * with `app.listen`, and to stop, drain or restart it calls `server.close`.
 */
export function whileListening(app: Express, work: { start(): void; halt(): void }): void {
    const listening = new Set<Server>();
    const listen = app.listen as (...args: unknown[]) => Server;

    app.listen = ((...args: unknown[]) => {
        const server = listen.apply(app, args);
        const close = server.close;
        const closing = (): void => {
            if (listening.delete(server) && listening.size === 0) work.halt();
        };
        server.on('listening', () => {
            listening.add(server);
            work.start();
        });
        // The 'close' event alone is too late: it waits for every open connection.
        server.close = (callback) => {
            closing();
            return close.call(server, callback);
        };
        server.on('close', closing);
        return server;
    }) as Express['listen'];
}
