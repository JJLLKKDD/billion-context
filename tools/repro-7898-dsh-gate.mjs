import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";

// Usage: node repro-7898-dsh-gate.mjs <host node_modules> <bili package> active|stock [--expect-inject-error]
const [modules, bili, mode, expected] = process.argv.slice(2);
assert.ok(modules && bili && ["active", "stock"].includes(mode));
const root = fs.mkdtempSync(path.join(os.tmpdir(), "dsh-gate-7898-"));
const version = (pkg) => JSON.parse(fs.readFileSync(path.join(pkg, "package.json"), "utf8")).version;
const pkgDir = (name) => path.resolve(modules, "@deepseek-ai", name);
const bootPkg = pkgDir("dsh-app-boot");
const gate = path.resolve(bili, "dist", "agent", "dsh-compaction-gate.js");
const gateService = "biliBasicCompactionPolicy";
const observedKey = "issue7898ResolvedPreset";
let ctx;
try {
    process.env.DSH_HOME = root;
    process.env.DSH_TELEMETRY_DISABLED = "1";
    for (const base of ["CONFIG", "CACHE", "DATA", "STATE"]) process.env[`XDG_${base}_HOME`] = path.join(root, base);
    // The separate bili-native entry normally declares ownership. Exercise both verdicts.
    if (mode === "active") globalThis.__BILI_DSH_COMPACTION_VERDICT__ = "active";

    const observer = path.join(root, "observe-preset.mjs");
    fs.writeFileSync(observer, `export const inject = ["${gateService}"];
export function apply(ctx, config) {
    globalThis.${observedKey} = { owner: ctx.${gateService}.owner, rows: config.plugins };
}`);
    const config = path.join(root, "cordis.yml");
    fs.writeFileSync(config, JSON.stringify([
        { id: "bili-compaction-gate", name: pathToFileURL(gate).href },
        { id: "observed-preset", name: pathToFileURL(observer).href, inject: [gateService], config: { plugins: [
            { name: "@deepseek-ai/dsh-compaction-basic" }, { name: "@deepseek-ai/dsh-command-compact" }, { name: "unrelated-row" },
        ] } },
    ]));
    const { boot } = await import(pathToFileURL(path.join(bootPkg, "lib", "index.js")).href);
    const info = { node: process.version, appBoot: version(bootPkg), cordis: version(pkgDir("cordis")),
        loader: version(pkgDir("cordis-plugin-loader")), bili: version(bili), mode };
    ctx = await boot("issue7898", config);
    const preset = globalThis[observedKey];
    const entries = [...ctx.get("loader").entries()];
    const gateEntry = entries.find((entry) => entry.options.id === "bili-compaction-gate");
    const observerEntry = entries.find((entry) => entry.options.id === "observed-preset");
    assert.ok(gateEntry && observerEntry, "both configured entries reached the DSH loader");
    const gateFiber = gateEntry.fiber;
    const observerFiber = observerEntry.fiber;
    const service = ctx.get(gateService);
    console.log(JSON.stringify({ ...info, gateState: gateFiber.state, observerState: observerFiber.state,
        serviceOwner: service?.owner ?? null, preset: preset ?? null }));
    if (expected === "--expect-inject-error") {
        assert.equal(gateFiber.state, 3);
        await assert.rejects(gateFiber.await(), /cannot get property "agentPresets" without inject/);
        assert.equal(observerFiber.state, 0);
        assert.equal(preset, undefined);
        assert.equal(service, undefined);
    } else {
        assert.equal(gateFiber.state, 2);
        assert.equal(observerFiber.state, 2);
        assert.equal(preset.owner, "billion-context");
        assert.deepEqual(preset.rows.map((r) => r.disabled === true), [mode === "active", mode === "active", false]);
    }
} finally {
    if (ctx) await ctx.fiber.dispose();
    fs.rmSync(root, { recursive: true, force: true, maxRetries: 4 });
}
