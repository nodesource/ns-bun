// Where Bun's own modules report to the N|Solid agent's tracing and metrics (internal/nsolid/tracing.ts). The agent
// sets these on each thread it watches; elsewhere they stay undefined, and a module only checks one property.

export default {
  /**
   * node:http's server, around the `'request'` event: a scope in which the request's span is the active one,
   * disposed of once the listeners have run.
   */
  httpServerRequest: undefined as ((request: unknown, response: unknown) => Disposable) | undefined,
  /**
   * node:dns, before its binding starts a query (internal/dns.ts): 0 for a lookup, 1 for a lookupService, 2 for a
   * resolve. `request` is the query's request object, which `dns.lookup()` also returns to the application.
   */
  dnsQueryStart: undefined as ((request: object, operation: number, host: string, port?: number) => void) | undefined,
  /** node:dns, as a query completes and before its callback runs: the answer the application gets, unless it failed. */
  dnsQueryEnd: undefined as ((request: object, failed: boolean, answer?: unknown) => void) | undefined,
};
