/** A copied message; no native allocation survives receive(). */
export interface Message {
  readonly payload: Uint8Array;
  readonly source: string;
  readonly sourcePort: string;
  readonly schema: bigint | undefined;
  readonly timestamp: bigint | undefined;
}

/** In one result `dropped` is never larger than `received`. */
export interface SubscriberStats {
  /** Every live sample that reached the receive buffer, those dropped later included. */
  readonly received: bigint;
  /** The received samples that a full buffer threw away before they could be read. */
  readonly dropped: bigint;
}

export class ReinyError extends Error {
  readonly status: number;
  constructor(message: string, status: number);
}

/** Select the native library before creating any objects. */
export function loadLibrary(path?: string): void;

export class LocalBus {
  private constructor();
  static new(): LocalBus;
  connect(id: string, domain: string, moduleBindingsPath: string): Session;
  dispose(): void;
}

export class Session {
  private constructor();
  static open(id: string, domain: string, zenohConfig: string | undefined, moduleBindingsPath: string): Session;
  publisher(name: string, typeName: string, schema: bigint): Publisher;
  subscriber(name: string, typeName: string, schema: bigint): Subscription;
  ready(): void;
  shutdown(): void;
  isShutdown(): boolean;
  dispose(): void;
}

export class Publisher {
  private constructor();
  send(payload: Uint8Array): void;
  dispose(): void;
}

export class Subscription {
  private constructor();
  /** Blocks the calling thread until a message arrives or the deadline expires. */
  receive(timeoutMs: number): Message | undefined;
  stats(): SubscriberStats;
  dispose(): void;
}
