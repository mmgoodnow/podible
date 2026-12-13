/** A typed retry instruction. Never infer retryability from text in a response. */
export class ProviderFailure extends Error {
  constructor(message: string, readonly retryAfterMs: number, readonly retryable: boolean) {
    super(message);
  }
}
