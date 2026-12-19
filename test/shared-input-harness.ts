import assert from "node:assert/strict";
import type { CountyPlan } from "../src/county-plan.ts";

export type HandlerFn = (ctx: unknown, input?: unknown) => Promise<unknown>;
export type ServiceDef = { name: string; object?: Record<string, HandlerFn> };
export type HarnessHooks = {
  beforeRun?: (
    service: string,
    key: string,
    name: string,
  ) => Promise<void> | void;
  afterRun?: (
    service: string,
    key: string,
    name: string,
  ) => Promise<void> | void;
  beforeInvoke?: (service: string, key: string, method: string) => void;
};

export const COMMIT_A = "a".repeat(40);
export const COMMIT_B = "b".repeat(40);
export const COMMIT_C = "c".repeat(40);
export const pacing = { minGapMs: 100, concurrency: 1 };
export const openGate = () => ({
  acquire: async () => "permit",
  release: async () => {},
  challenge: async () => {},
});

export function createRuntimeHarness(
  definitions: ServiceDef[],
  hooks?: HarnessHooks,
) {
  const byName = new Map(
    definitions.filter((d) => d.object).map((d) => [d.name, d.object!]),
  );
  const stores = new Map<string, Map<string, unknown>>();
  const sent: {
    to: string;
    key: string;
    method: string;
    input: unknown;
    delayMs?: number;
  }[] = [];
  let now = Date.parse("2026-12-19T10:00:00Z");

  const makeCtx = (service: string, key: string) => {
    const id = service + "::" + key;
    const state = stores.get(id) ?? stores.set(id, new Map()).get(id)!;
    let inRun = false;
    const guard = (op: string) => {
      if (inRun)
        throw Error(`Restate ctx.${op} must never be called inside ctx.run`);
    };
    const makeClient =
      (record: boolean) => (def: { name: string }, target: string) =>
        new Proxy(
          {},
          {
            get:
              (_t, method: string) =>
              async (input: unknown, opts?: unknown) => {
                guard(record ? "objectSendClient" : "objectClient");
                if (record) {
                  const rawOpts =
                    opts &&
                    typeof opts === "object" &&
                    "getOpts" in opts &&
                    typeof (opts as { getOpts?: unknown }).getOpts ===
                      "function"
                      ? (
                          opts as {
                            getOpts: () => {
                              delay?: number | { milliseconds?: number };
                            };
                          }
                        ).getOpts()
                      : (opts as
                          | { delay?: number | { milliseconds?: number } }
                          | undefined);
                  const delayMs =
                    typeof rawOpts?.delay === "number"
                      ? rawOpts.delay
                      : rawOpts?.delay?.milliseconds;
                  sent.push({
                    to: def.name,
                    key: target,
                    method,
                    input,
                    ...(delayMs !== undefined ? { delayMs } : {}),
                  });
                  return null;
                }
                return invoke(def.name, target, method, input);
              },
          },
        );
    return {
      key,
      get: async (k: string) => {
        guard("get");
        return structuredClone(state.get(k) ?? null);
      },
      set: (k: string, v: unknown) => {
        guard("set");
        state.set(k, structuredClone(v));
      },
      clear: (k: string) => {
        guard("clear");
        state.delete(k);
      },
      date: {
        now: async () => {
          guard("date.now");
          return now;
        },
      },
      run: async (name: string, fn: () => Promise<unknown>) => {
        guard("run");
        await hooks?.beforeRun?.(service, key, name);
        inRun = true;
        let out: unknown;
        try {
          out = await fn();
        } finally {
          inRun = false;
        }
        await hooks?.afterRun?.(service, key, name);
        return out;
      },
      objectClient: makeClient(false),
      objectSendClient: makeClient(true),
    };
  };

  async function invoke<T = unknown>(
    service: string,
    key: string,
    method: string,
    input?: unknown,
  ): Promise<T> {
    hooks?.beforeInvoke?.(service, key, method);
    const fn = byName.get(service)?.[method];
    assert.ok(fn, `Missing handler ${service}/${method}`);
    return (await fn(makeCtx(service, key), structuredClone(input))) as T;
  }

  return {
    invoke,
    sent,
    advanceClock(ms: number) {
      now += ms;
    },
  };
}

export function pinalConfig(list: string, batchSize?: number) {
  return {
    state: "AZ",
    hosts: ["assessor.pinal.example.org"],
    dataGroups: ["County", "Tax", "Sales History"],
    sources: {
      assessor: { list, batchSize, pacing },
    },
  };
}

export function pinalPlan(configCommit = COMMIT_A): CountyPlan {
  return {
    version: 1,
    configCommit,
    state: "AZ",
    county: "Pinal",
    scriptCounty: "pinal",
    fips: "04021",
    dataGroups: ["County", "Tax", "Sales History"],
    sources: {
      assessor: { mode: "direct", host: "assessor.pinal.example.org" },
    },
    datasets: { parcel_detail: { sources: ["assessor"] } },
    transforms: {
      county: { dataset: "parcel_detail" },
      tax: { dataset: "parcel_detail" },
      sales_history: { dataset: "parcel_detail" },
    },
    publications: {
      County: ["county"],
      Tax: ["tax"],
      "Sales History": ["sales_history"],
    },
  };
}
