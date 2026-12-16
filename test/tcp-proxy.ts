import net from 'node:net';

type Mode = 'pass' | 'blackhole' | 'reset';

/**
 * A TCP proxy in front of PostgreSQL that a test can break on purpose, to
 * simulate a worker losing its database connection:
 *
 * - blackhole(): every byte is silently dropped and connections stay open,
 *   like a network partition. Queries hang with no error.
 * - reset(): every connection is torn down and new ones are refused.
 *   Queries fail fast with a connection error.
 */
export class TcpProxy {
  private server: net.Server | null = null;
  private readonly sockets = new Set<net.Socket>();
  private mode: Mode = 'pass';
  private readonly targetHost: string;
  private readonly targetPort: number;
  port = 0;

  constructor(targetHost: string, targetPort: number) {
    this.targetHost = targetHost;
    this.targetPort = targetPort;
  }

  async start(): Promise<number> {
    this.server = net.createServer((client) => this.onConnection(client));
    await new Promise<void>((resolve) => this.server!.listen(0, '127.0.0.1', resolve));
    this.port = (this.server!.address() as net.AddressInfo).port;
    return this.port;
  }

  /** Rewrites a connection string to go through this proxy. */
  url(connectionString: string): string {
    const u = new URL(connectionString);
    u.hostname = '127.0.0.1';
    u.port = String(this.port);
    return u.toString();
  }

  private track(s: net.Socket): void {
    this.sockets.add(s);
    s.on('close', () => this.sockets.delete(s));
    s.on('error', () => s.destroy());
  }

  private onConnection(client: net.Socket): void {
    this.track(client);
    if (this.mode === 'reset') {
      client.destroy();
      return;
    }
    if (this.mode === 'blackhole') {
      // Accept, then never answer.
      client.on('data', () => undefined);
      return;
    }
    const upstream = net.connect(this.targetPort, this.targetHost);
    this.track(upstream);
    client.pipe(upstream);
    upstream.pipe(client);
    client.on('close', () => upstream.destroy());
    upstream.on('close', () => client.destroy());
  }

  blackhole(): void {
    this.mode = 'blackhole';
    for (const s of this.sockets) {
      s.unpipe();
      s.removeAllListeners('data');
      s.on('data', () => undefined); // keep reading and discarding
    }
  }

  reset(): void {
    this.mode = 'reset';
    for (const s of this.sockets) s.destroy();
  }

  async close(): Promise<void> {
    for (const s of this.sockets) s.destroy();
    await new Promise<void>((resolve) => (this.server ? this.server.close(() => resolve()) : resolve()));
  }
}
