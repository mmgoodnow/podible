// Verification can yield to another request. Recheck ownership before the
// synchronous selection transaction, including on the negative path.
export async function activateVerified<T>(input: {
  verify(): Promise<boolean>;
  assertActive?(): void;
  promote(): T | Promise<T>;
  unverified(): T;
}): Promise<T> {
  input.assertActive?.();
  const verified = await input.verify();
  input.assertActive?.();
  return verified ? input.promote() : input.unverified();
}
