/** Refuse what JSON would silently change or drop. */
export function check(v: unknown, where: string): void {
  switch (typeof v) {
    case "string":
    case "boolean":
      return;
    case "number":
      if (Number.isFinite(v)) return;
      throw new TypeError(`${where} is ${v}, which JSON cannot hold`);
    case "object": {
      if (v === null) return;
      if (Array.isArray(v)) {
        // Not forEach: it skips holes, which JSON turns into null.
        for (let i = 0; i < v.length; i++) check(v[i], `${where}[${i}]`);
        return;
      }
      if ((v as any).constructor?.name === "Later") {
        throw new TypeError(
          `${where} is something that has not happened yet: return it on its own, or use .andThen()`,
        );
      }
      const proto = Object.getPrototypeOf(v);
      // null-prototype objects, and plain ones from any realm
      if (proto !== null && Object.getPrototypeOf(proto) !== null) {
        const what = v instanceof Promise ? "a Promise" : `a ${v.constructor?.name ?? "class instance"}`;
        throw new TypeError(`${where} is ${what}: use plain objects, arrays and values`);
      }
      for (const [k, x] of Object.entries(v)) if (x !== undefined) check(x, `${where}.${k}`);
      return;
    }
    default:
      throw new TypeError(`${where} is ${typeof v}: use plain objects, arrays and values`);
  }
}
