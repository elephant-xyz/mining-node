// What the settings files may hold, as the node of this dashboard's release
// checks them: generated from the node's own schema, see deploy/config-schema.ts.
// The node here may be older or newer, so nothing in it may stop anybody.
import generated from "./config-schema.json" with { type: "json" };

export type Schema = {
  type?: string;
  const?: unknown;
  enum?: string[];
  anyOf?: Schema[];
  oneOf?: Schema[];
  properties?: Record<string, Schema>;
  additionalProperties?: boolean | Schema;
  required?: string[];
  items?: Schema;
  minItems?: number;
  pattern?: string;
  minimum?: number;
  exclusiveMinimum?: number;
  maximum?: number;
  default?: unknown;
  description?: string;
};

/** config.yaml is "". */
export const schemaOf = (name: string): Schema =>
  // Its own type spells out every setting.
  (generated as unknown as Record<string, Schema>)[name ? "county" : "shared"]!;

/** The kinds of value a setting may have. */
export const kinds = (schema: Schema): Schema[] =>
  (schema.anyOf ?? schema.oneOf)?.flatMap(kinds) ?? [schema];

/** A setting inside another one; null when the schema does not know it. */
export function inside(schema: Schema, key: string): Schema | null {
  const found = kinds(schema).flatMap(
    ({ properties = {}, additionalProperties: other }) =>
      Object.hasOwn(properties, key)
        ? properties[key]!
        : typeof other === "object"
          ? other
          : [],
  );
  return found.length > 1 ? { ...found[0], anyOf: found } : (found[0] ?? null);
}

/** What the node accepts, in words. */
export function accepts(schema: Schema): string {
  const words = kinds(schema).map((s) => {
    if (s.const !== undefined) return String(s.const);
    if (s.enum) return `one of ${s.enum.join(", ")}`;
    switch (s.type) {
      case "integer":
      case "number": {
        const whole = s.type === "integer";
        const least = s.minimum ?? (whole && s.exclusiveMinimum === 0 ? 1 : 0);
        return `a ${whole ? "whole " : ""}number from ${least}${s.maximum === undefined ? "" : ` to ${s.maximum}`}`;
      }
      case "boolean":
        return "true or false";
      case "array":
        return "a list";
      case "object":
        return "a group of settings";
      case "string":
        return "text";
      default:
        return s.type ?? "anything";
    }
  });
  return [...new Set(words)].join(", or ");
}
