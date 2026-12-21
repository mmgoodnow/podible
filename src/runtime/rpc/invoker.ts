// The call site is deliberately shared by both protocols, including streams.
// No receiver, raw context or other arguments reach the decision.
export const rpcInvoker = {
  invoke<D, I, R>(
    _name: string,
    operation: (dependencies: D, input: I) => R,
    dependencies: D,
    input: I,
    _userId: number | null,
  ): R {
    return operation(dependencies, input);
  },
};
