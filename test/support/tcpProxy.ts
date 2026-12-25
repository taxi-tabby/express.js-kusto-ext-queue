import { connect, createServer } from 'net';
import type { AddressInfo, Server, Socket } from 'net';

/** When to cut: before the text arrives, or when the server has answered, but before anybody hears of it. */
export type Moment = 'before' | 'after';

/** Stands between an extension and a real server, to take that server away without stopping it. */
export class TcpProxy {
    private port = 0;
    private server: Server | undefined;
    private readonly pairs = new Set<Socket[]>();
    private holding = false;
    private refusing = false;
    private ignoring = false;
    /** How many there have been in all. */
    attempts = 0;
    private trap: { text: string; moment: Moment; sprung: () => void } | undefined;
    private stop: { text: string; reached: (goOn: () => void) => void } | undefined;

    private constructor(private readonly target: { host: string; port: number }) {}

    /** The address of the server through a new proxy. */
    static async before(url: string): Promise<{ proxy: TcpProxy; url: string }> {
        const address = new URL(url);
        const proxy = new TcpProxy({ host: address.hostname, port: Number(address.port) });
        await proxy.up();
        address.hostname = '127.0.0.1';
        address.port = String(proxy.port);
        return { proxy, url: address.href };
    }

    /** How many are open. */
    get connections(): number {
        return this.pairs.size;
    }

    /** Accepts connections, on the same port each time. */
    async up(): Promise<void> {
        if (this.server) return;
        const server = createServer((client) => {
            this.attempts++;
            if (this.refusing) client.on('error', () => undefined).destroy();
            else this.join(client, connect(this.target));
        });
        await new Promise<void>((resolve, reject) => server.once('error', reject).listen(this.port, '127.0.0.1', resolve));
        this.port = (server.address() as AddressInfo).port;
        this.server = server;
    }

    /** Cuts all connections and refuses new ones. */
    async down(): Promise<void> {
        const { server } = this;
        this.server = undefined;
        const closed = new Promise((resolve) => (server ? server.close(resolve) : resolve(undefined)));
        for (const pair of this.pairs) for (const socket of pair) socket.destroy();
        await closed;
    }

    /** The same, but each attempt to connect is counted, because it is closed only after it was accepted. */
    refuse(refusing: boolean): void {
        this.refusing = refusing;
        if (refusing) for (const pair of this.pairs) for (const socket of pair) socket.destroy();
    }

    /** Cuts all connections, and accepts new ones on which nothing ever comes back, like another proxy whose server is away. */
    ignore(ignoring: boolean): void {
        this.ignoring = ignoring;
        if (ignoring) for (const pair of this.pairs) for (const socket of pair) socket.destroy();
    }

    /** Keeps connections open but passes nothing on, like a server that has stopped answering. */
    hold(holding: boolean): void {
        this.holding = holding;
        for (const pair of this.pairs) for (const socket of pair) holding ? socket.pause() : socket.resume();
    }

    /** Forgets the connections that are open, but does not close them, like a router that was started anew. Later ones work. */
    forget(): void {
        for (const pair of this.pairs) for (const socket of pair) socket.pause();
    }

    /** Cuts the first connection on which `text` is sent. Resolves when that has happened. */
    cut(text: string, moment: Moment): Promise<void> {
        return new Promise((resolve) => (this.trap = { text, moment, sprung: resolve }));
    }

    /** Holds back `text` on its way to the server, and all that follows on the same connection. Resolves with what lets it go on. */
    stall(text: string): Promise<() => void> {
        return new Promise((resolve) => (this.stop = { text, reached: resolve }));
    }

    private join(client: Socket, target: Socket): void {
        const pair = [client, target];
        this.pairs.add(pair);
        const part = (): void => {
            this.pairs.delete(pair);
            for (const socket of pair) socket.destroy();
        };
        for (const socket of pair) {
            socket.on('error', () => undefined);
            socket.on('close', part);
        }
        let silent = false;
        target.on('data', (data) => silent || client.write(data));
        client.on('data', (data) => {
            const { trap, stop } = this;
            if (stop && data.includes(stop.text)) {
                this.stop = undefined;
                client.pause();
                return stop.reached(() => void (target.write(data), client.resume()));
            }
            if (!trap || !data.includes(trap.text)) return target.write(data);
            this.trap = undefined;
            const spring = (): void => {
                part();
                trap.sprung();
            };
            if (trap.moment === 'before') return spring();
            silent = true;
            target.once('data', () => setTimeout(spring, 50)); // the answer may come in several parts
            target.write(data);
        });
        if (this.holding || this.ignoring) for (const socket of pair) socket.pause();
    }
}
