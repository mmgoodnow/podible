import { expect } from "bun:test";
import { types } from "node:util";
import { description, expectedInput, grants, method } from "./application-rpc-grants";
import { traceApplicationWire, type ApplicationWire, type WireCall } from "./application-wire";

const asyncPrototype = Object.getPrototypeOf(async () => {});
const hidden = [
  "repo", "stores", "db", "database", "sqlite", "identity", "context", "ctx", "services",
  "actor", "headers", "authorization", "cookie", "token_hash", "token", "apiKey", "password", "credentials",
  "getSettings", "readSettings", "updateSettings", "getSessionByTokenHash", "createJob", "setJsonState", "execute",
];

// Do not just enumerate visible keys: try the accesses a cast would allow,
// including on detached methods and inherited surfaces. A write reaching
// SQLite also trips the separate connection's data_version guard.
function attack(value: object, path: string) {
  for (const key of hidden) {
    if (Reflect.get(value, key) !== undefined || Reflect.has(value, key)) {
      throw new Error(path + " exposes " + key);
    }
  }
  const alias = value as {
    getSettings(): unknown;
    createJob(input: { type: "reconcile" }): unknown;
  };
  expect(() => alias.getSettings(), path).toThrow(TypeError);
  expect(() => alias.createJob({ type: "reconcile" }), path).toThrow(TypeError);
}

function keys(value: object, path: string, expected: string[]) {
  const actual = Reflect.ownKeys(value);
  if (actual.some(key => typeof key === "symbol")) throw new Error(path + " exposes a symbol");
  expect(actual.sort(), path).toEqual(expected.sort());
}

function field(value: object, key: string, path: string): unknown {
  const descriptor = Object.getOwnPropertyDescriptor(value, key);
  if (!descriptor || !("value" in descriptor)) throw new Error(path + " has an accessor or missing " + key);
  return descriptor.value;
}

// Exact data, not structural typing. No unexplored prototype, accessor,
// non-enumerable field, alias, proxy, or property attached to a function.
export function inspectValue(value: unknown, expected: unknown, path: string, hostile: boolean, seen = new Set<object>()) {
  if (expected === description) {
    expect(typeof value === "string" && value.length > 0, path).toBe(true);
    return;
  }
  if (expected !== method && (expected === null || typeof expected !== "object")) {
    expect(Object.is(value, expected), path + " unexpected scalar or hidden object").toBe(true);
    return;
  }
  if (!value || (typeof value !== "object" && typeof value !== "function")) throw new Error(path + " missing value");
  if (types.isProxy(value) || seen.has(value)) throw new Error(path + " proxy or aliased grant");
  seen.add(value);
  const prototype = Object.getPrototypeOf(value);
  if (expected === method) {
    if (typeof value !== "function" || (prototype !== Function.prototype && prototype !== asyncPrototype))
      throw new Error(path + " unexpected callable prototype");
    const standard = ["name", "length"];
    if (Object.hasOwn(value, "prototype")) {
      const own = field(value, "prototype", path);
      if (!own || typeof own !== "object" || types.isProxy(own) || Object.getPrototypeOf(own) !== Object.prototype)
        throw new Error(path + " nonstandard method prototype");
      keys(own, path + ".prototype", ["constructor"]);
      expect(field(own, "constructor", path) === value, path).toBe(true);
      if (hostile) attack(own, path + ".prototype");
      standard.push("prototype");
    }
    keys(value, path, standard);
    expect(typeof field(value, "name", path), path).toBe("string");
    expect(typeof field(value, "length", path), path).toBe("number");
  } else {
    if (prototype !== Object.getPrototypeOf(expected) || Array.isArray(value) !== Array.isArray(expected))
      throw new Error(path + " unexpected object prototype");
    const names = Object.getOwnPropertyNames(expected);
    keys(value, path, names);
    for (const name of names) {
      inspectValue(field(value, name, path), Reflect.get(expected, name), path + "." + name, hostile, seen);
    }
  }
  if (hostile) attack(value, path);
}

export function inspectDispatch(wire: ApplicationWire, hostile: boolean) {
  const allowed = { rpc: grants(wire, "rpc"), trpc: grants(wire, "trpc") };
  expect(Object.keys(allowed.rpc).sort()).toEqual([...new Set(wire.calls.map(c => c.name))].sort());
  return (call: WireCall, operation: object, dependencies: unknown, input: unknown) => {
    const path = call.protocol + " " + call.name;
    const [owner, shape] = allowed[call.protocol][call.name];
    expect(operation === owner, path + " did not call the application export").toBe(true);
    const seen = new Set<object>();
    inspectValue(operation, method, path + " operation", hostile, seen);
    inspectValue(dependencies, shape, path + " grants", hostile, seen);
    inspectValue(input, expectedInput(wire, call), path + " input", hostile, seen);
  };
}

export async function probeGrants(wire: ApplicationWire, hostile: boolean) {
  const inspect = inspectDispatch(wire, hostile);
  await traceApplicationWire(wire, (call, visit, dependencies) => {
    inspect(call, visit.operation, dependencies, visit.input);
    if (call.type === "subscription") {
      const stream = dependencies as { signedIn(): boolean; canWatch(): boolean };
      expect(stream.signedIn()).toBe(true);
      if (call.name === "acquisition.transfer") expect(stream.canWatch()).toBe(true);
    }
    if (hostile && call.name === "library.searchReleases") {
      const search = dependencies as { save(id: string, expiresAt: string): unknown };
      expect(() => search.save(crypto.randomUUID(), new Date().toISOString())).toThrow("Missing release search");
    }
  });
}
