// #7366 (PR #6785 family): on a watermark-HIT turn in a pinned (2x2)
// session, the rows written for the NEW tail messages must carry the
// CLIENT-DECLARED host msgids — not the content-hash ids minted when the
// tail fragment is re-converted by openaiToCore. Pre-fix, snapshotMessages
// took wpHit.windowCores (fresh h_… ids) and ingest (INSERT OR IGNORE on
// (session_id, seq) — msg_id write-once) wrote h_… into the ledger for
// every post-seed row. The next turn's KDD#22 tail-overlap check then
// compared declared host ids against h_… rows → guaranteed drift → the
// session was locked into permanent full/incremental alternation and the
// tail-only steady state was unreachable.

import assert from "node:assert/strict";
import http from "node:http";
import { once } from "node:events";
import { mkdtempSync, rmSync } from "node:fs";
import { join } from "node:path";
import { tmpdir } from "node:os";
import test from "node:test";
import { DatabaseSync } from "node:sqlite";
import { defaultConfig, formatTagTime } from "acp-kernel";
import { startServer } from "../src/server.ts";
import type { ProxyOptions } from "../src/config.ts";
import { SessionStore, _setStoreForTest } from "../src/persist.ts";
import { getSession } from "../src/session.ts";
import { _setForTest as setRegistryForTest } from "../src/registry.ts";
import { setLogCapture } from "../src/logger.ts";

const MODEL = "gpt-test";

function listen(server: http.Server): Promise<void> {
    if (server.listening) return Promise.resolve();
    return once(server, "listening").then(() => undefined);
}
function close(server: http.Server): Promise<void> {
    return new Promise((resolve, reject) => server.close((error) => (error ? reject(error) : resolve())));
}

const msg = (role: "user" | "assistant", i: number) =>
    ({ role, content: `${role}-message-${i} ${"x".repeat(64)}-${i}` });

test("pinned watermark-HIT turns ledger the DECLARED tail ids (#7366)", async (t) => {
    const dir = mkdtempSync(join(tmpdir(), "pf-hit-ledger-ids-"));
    test.after(() => rmSync(dir, { recursive: true, force: true }));
    for (const key of ["XDG_STATE_HOME", "XDG_DATA_HOME", "XDG_CACHE_HOME", "XDG_CONFIG_HOME"]) process.env[key] = dir;
    process.env.BILI_STORAGE_UNIFIED = "full";
    process.env.BILI_ROLLOUT_EGRESS_PLANE = "0";
    const savedWm = process.env.BILI_ROLLOUT_PLUGIN_FULL_RESEND_WATERMARK;
    const savedInc = process.env.BILI_ROLLOUT_PLUGIN_MSG_ID_INCREMENTAL;
    const savedToggle = process.env.BILI_MESSAGE_TIMESTAMPS;
    process.env.BILI_MESSAGE_TIMESTAMPS = "1";
    process.env.BILI_ROLLOUT_PLUGIN_FULL_RESEND_WATERMARK = "1";
    process.env.BILI_ROLLOUT_PLUGIN_MSG_ID_INCREMENTAL = "1";
    const logs: string[] = [];
    setLogCapture((_lvl, m) => { logs.push(m); });
    try {
        setRegistryForTest({});
        const store = new SessionStore({ dir: join(dir, "sessions"), enabled: true, debounceMs: 15 });
        _setStoreForTest(store);
        const upstreamTimeHeaders: unknown[] = [];
        let upstreamMessages: { role: string; content: string }[] = [];
        const upstream = http.createServer((req, res) => {
            upstreamTimeHeaders.push(req.headers["x-bili-dsh-message-times"]);
            const chunks: Buffer[] = [];
            req.on("data", (chunk: Buffer) => chunks.push(chunk));
            req.on("end", () => {
                upstreamMessages = JSON.parse(Buffer.concat(chunks).toString("utf8")).messages ?? [];
                res.writeHead(200, { "content-type": "application/json" });
                if (req.url?.endsWith("/responses")) {
                    res.end(JSON.stringify({ id: "resp-test", object: "response", status: "completed", model: MODEL,
                        output: [{ type: "message", role: "assistant", content: [{ type: "output_text", text: "ok" }] }],
                        usage: { input_tokens: 10, output_tokens: 5, total_tokens: 15 } }));
                    return;
                }
                res.end(JSON.stringify({
                    id: "chatcmpl-test", object: "chat.completion", model: MODEL,
                    choices: [{ index: 0, message: { role: "assistant", content: "ok" }, finish_reason: "stop" }],
                    usage: { prompt_tokens: 10, completion_tokens: 5, total_tokens: 15 },
                }));
            });
        });
        upstream.listen(0, "127.0.0.1");
        await listen(upstream);
        const llmUrl = `http://127.0.0.1:${(upstream.address() as { port: number }).port}`;
        const opts: ProxyOptions = {
            port: 0, host: "127.0.0.1", upstream: llmUrl,
            routes: { [llmUrl]: { models: { [MODEL]: { context: 400_000 } } } },
            modelContextLimit: 400_000, kernelConfig: defaultConfig(400_000),
            compress: { injectTool: true, injectNudge: false },
            promptCache: { routing: "auto" }, sessionHeader: "x-acp-session",
            log: true, debug: true, passthrough: false, autoUpdate: false,
            compat: { roles: {} }, streamErrorShape: "protocol", passthroughSource: null,
            autoRestartOnUpdate: false, updateTag: "latest", advisoryCheck: false, releaseNotesCheck: false,
            mitm: { enabled: false, domains: [] },
        };
        const srv = await startServer(opts);
        await listen(srv);
        try {
            const proxyPort = (srv.address() as { port: number }).port;
            const sessionId = "conv-pf-hit-ledger-ids";
            const post = async (
                messages: unknown[],
                headers: Record<string, string> = {},
                extraBody: Record<string, unknown> = {},
                path: "chat/completions" | "responses" = "chat/completions",
            ): Promise<Map<string, string>> => {
                const resp = await fetch(`http://127.0.0.1:${proxyPort}/v1/${path}`, {
                    method: "POST",
                    headers: { "content-type": "application/json", "x-bili-plugin": "opencode", "x-acp-session": sessionId, ...headers },
                    body: JSON.stringify({ model: MODEL, stream: false, [path === "responses" ? "input" : "messages"]: messages, ...extraBody }),
                });
                assert.equal(resp.status, 200, `expected 200, headers=${JSON.stringify(headers)}`);
                await resp.text();
                return new Map([...resp.headers].map(([k, v]) => [k.toLowerCase(), v]));
            };
            const settle = async (sid = sessionId) => {
                const ok = await store.afterNextFlush(sid);
                assert.ok(ok, "first debounced flush landed");
                assert.ok(await store.afterNextFlush(sid), "second flush settled");
            };
            const idRows = (sid = sessionId) => {
                const db = new DatabaseSync(join(dir, "sessions", "index.db"), { readOnly: true });
                try {
                    const stmt = db.prepare("SELECT seq, msg_id, retired_at, ts FROM messages WHERE session_id = ? ORDER BY seq");
                    return (stmt.all(sid) as unknown as { seq: number; msg_id: string; retired_at: number | null; ts: number }[]);
                } finally {
                    db.close();
                }
            };

            const hostId = (i: number) => `host-id-${i}`;
            const seed = [msg("user", 0), msg("assistant", 1), msg("user", 2), msg("assistant", 3), msg("user", 4), msg("assistant", 5)];

            // Turn 1: seed — full msgid list in the body (bootstrap form).
            const h1 = await post(seed, {}, { biliMsgIds: [0, 1, 2, 3, 4, 5].map(hostId) });
            assert.equal(h1.get("x-bili-pf-seq"), "6", "seed turn stamps the watermark seq");
            await settle();
            const r1 = idRows();
            assert.equal(r1.length, 6, "seed rows ingested");
            assert.deepEqual(
                r1.map((r) => r.msg_id),
                [0, 1, 2, 3, 4, 5].map(hostId),
                "seed rows carry the declared host ids",
            );

            // Turn 2: +1 message, KDD#22 tail form (count + anchor/new ids).
            // Must be a fastpath HIT — and the NEW row must land with the
            // declared id, not a content-hash mint.
            logs.length = 0;
            const h2 = await post([...seed, msg("user", 6)], {
                "x-bili-pf-count": "6",
                "x-bili-pf-tail-ids": `${hostId(5)},${hostId(6)}`,
            });
            assert.equal(h2.get("x-bili-pf-seq"), "7", "hit turn re-stamps the watermark");
            assert.ok(
                logs.some((l) => l.includes("fastpath HIT") && l.includes(sessionId)),
                `turn 2 must be a fastpath HIT (log: ${logs.filter((l) => l.includes("fastpath")).slice(0, 4).join(" | ")})`,
            );
            await settle();
            const r2 = idRows();
            assert.equal(r2.length, 7, "all 7 rows present after the window save");
            assert.ok(r2.every((r) => r.retired_at === null), "the window save retires nothing");
            assert.equal(r2[6].msg_id, hostId(6), `the HIT-turn new row must carry the DECLARED id (got ${r2[6].msg_id})`);
            assert.deepEqual(
                r2.slice(0, 6).map((r) => r.msg_id),
                [0, 1, 2, 3, 4, 5].map(hostId),
                "prefix rows keep their declared ids",
            );

            // Turn 3: the STEADY state — the overlap check compares the
            // declared anchor (host-id-6) against the ledger. Pre-fix the
            // ledger held h_… here and this turn degraded to the full form.
            logs.length = 0;
            const h3 = await post([...seed, msg("user", 6), msg("assistant", 7)], {
                "x-bili-pf-count": "7",
                "x-bili-pf-tail-ids": `${hostId(6)},${hostId(7)}`,
            });
            assert.equal(h3.get("x-bili-pf-seq"), "8", "steady turn re-stamps the watermark");
            assert.ok(
                logs.some((l) => l.includes("fastpath HIT") && l.includes(sessionId)),
                `turn 3 must be a fastpath HIT (log: ${logs.filter((l) => l.includes("fastpath")).slice(0, 4).join(" | ")})`,
            );
            assert.ok(
                !logs.some((l) => l.includes(sessionId) && l.includes("tail drift")),
                `turn 3 must not log a tail drift (log: ${logs.filter((l) => l.includes(sessionId)).slice(-6).join(" | ")})`,
            );
            await settle();
            const r3 = idRows();
            assert.equal(r3[7].msg_id, hostId(7), `steady-turn new row carries the declared id (got ${r3[7].msg_id})`);

            // Negative direction (#3617): an UNPINNED session keeps the
            // legacy behavior — the HIT-turn window cores land with their
            // content-hash ids and no pin mode is advertised.
            const logs2 = logs;
            const unseed = [msg("user", 0), msg("assistant", 1), msg("user", 2)];
            const h4 = await post(unseed, { "x-acp-session": "conv-unpinned" } as Record<string, string>);
            void h4;
            logs2.length = 0;
            const h5 = await post([...unseed, msg("assistant", 3)], { "x-acp-session": "conv-unpinned" } as Record<string, string>, {});
            void h5;
            const unrows = (() => {
                const db = new DatabaseSync(join(dir, "sessions", "index.db"), { readOnly: true });
                try {
                    const stmt = db.prepare("SELECT seq, msg_id FROM messages WHERE session_id = ? ORDER BY seq");
                    return (stmt.all("conv-unpinned") as unknown as { seq: number; msg_id: string }[]);
                } finally {
                    db.close();
                }
            })();
            assert.equal(unrows.length, 4, "unpinned rows ingested");
            assert.ok(
                unrows[3].msg_id.startsWith("h_"),
                `unpinned sessions keep the legacy content-hash ids (got ${unrows[3].msg_id})`,
            );

            await t.test("old DSH plugin with pinned ids keeps each captured reply's time (#6070)", async (t) => {
                const sid = "conv-dsh-time-old-plugin";
                const evening = Date.UTC(2026, 10, 9, 22, 39, 22, 890);
                const later = evening + 71_000;
                const morning = evening + 8 * 60 * 60 * 1000;
                let now = evening;
                t.mock.method(Date, "now", () => now);
                const headers = { "x-bili-plugin": "dsh", "x-bili-plugin-conversation": sid, "x-bili-plugin-purpose": "conversation" };
                const wire = [msg("user", 0)];
                const ids = ["user-a", "reply-a", "user-b", "reply-b", "unmatched", "user-c"];
                const send = () => post(wire, headers, { biliMsgIds: ids.slice(0, wire.length) });
                await send();
                const session = getSession(sid);
                const stash = () => (session.metadata.handoffReply as { rows: { msgId: string; ts: number }[] }).rows[0];
                assert.match(stash().msgId, /^h_/);
                assert.equal(stash().ts, evening);

                now = later;
                wire.push({ role: "assistant", content: "ok" }, msg("user", 1));
                await send();
                assert.match(stash().msgId, /^h_[a-f0-9]+_1$/, "the second identical reply has its own codec occurrence id");
                assert.equal(stash().ts, later);
                now = morning;
                wire.push({ role: "assistant", content: "ok" }, { role: "assistant", content: "an uncaptured reply" }, msg("user", 2));
                await send();
                await settle(sid);
                const expected = [evening, evening, later, later, morning, morning];
                assert.deepEqual(idRows(sid).map(r => [r.msg_id, r.ts]), ids.map((id, i) => [id, expected[i]]));
                assert.deepEqual(ids.map(id => session.state.tsStamps?.[id]), expected);
                assert.equal(session.state.messageRefs.byRaw["reply-a"], "m00002");
                for (const [i, id] of ids.entries()) {
                    const ref = session.state.messageRefs.byRaw[id];
                    const tag = `time="${formatTagTime(expected[i]!)}">${ref}</acp>`;
                    assert.ok(upstreamMessages.some(m => m.content?.includes(tag)), `upstream missing ${tag}`);
                }

                // On an upgraded plugin the frame can be a few milliseconds later
                // than capture. Even a conflicting old frame cannot rewrite m00002.
                const frame = morning + 5;
                now += 10_000;
                wire.push({ role: "assistant", content: "ok" }, msg("user", 3));
                await post(wire, { ...headers, "x-bili-dsh-message-times": encodeURIComponent(JSON.stringify([
                    ["reply-a", now], ["reply-c", frame],
                ])) }, { biliMsgIds: [...ids, "reply-c", "user-d"] });
                await settle(sid);
                assert.equal(session.state.tsStamps?.["reply-a"], evening);
                assert.equal(session.state.tsStamps?.["reply-c"], frame);
                assert.equal(idRows(sid).find(r => r.msg_id === "reply-c")?.ts, frame);
            });

            await t.test("DSH Responses input binds its captured reply to the validated host id (#6070)", async (t) => {
                const sid = "conv-dsh-time-old-responses";
                const headers = { "x-bili-plugin": "dsh", "x-bili-plugin-conversation": sid, "x-bili-plugin-purpose": "conversation" };
                const evening = Date.UTC(2026, 10, 9, 22, 39, 22, 890);
                let now = evening;
                t.mock.method(Date, "now", () => now);
                const first = { type: "message", role: "user", content: "evening question" };
                await post([first], headers, { biliMsgIds: ["u1"] }, "responses");
                now += 8 * 60 * 60 * 1000;
                await post([first, { type: "message", role: "assistant", content: "ok" },
                    { type: "message", role: "user", content: "morning question" }],
                    headers, { biliMsgIds: ["u1", "a1", "u2"] }, "responses");
                await settle(sid);
                assert.deepEqual(idRows(sid).map(r => [r.msg_id, r.ts]), [["u1", evening], ["a1", evening], ["u2", now]]);
            });

            await t.test("a verified DSH watermark append keeps the new occurrence of a repeated captured reply (#6070)", async (t) => {
                const sid = "conv-dsh-time-old-window";
                const evening = Date.UTC(2026, 10, 9, 22, 39, 22, 890);
                let now = evening;
                t.mock.method(Date, "now", () => now);
                const headers = { "x-bili-plugin": "dsh", "x-bili-plugin-conversation": sid, "x-bili-plugin-purpose": "conversation" };
                const prefix = [msg("user", 0), { role: "assistant", content: "ok" }, msg("user", 1)];
                await post(prefix, headers, { biliMsgIds: ["u0", "a0", "u1"] });
                await settle(sid);
                now += 8 * 60 * 60 * 1000;
                logs.length = 0;
                await post([...prefix, { role: "assistant", content: "ok" }, msg("user", 2)], {
                    ...headers, "x-bili-pf-count": "3", "x-bili-pf-tail-ids": "u1,a1,u2",
                });
                await settle(sid);
                assert.ok(logs.some(line => line.includes("fastpath HIT") && line.includes(sid)));
                assert.equal(idRows(sid).find(r => r.msg_id === "a1")?.ts, evening);
            });

            await t.test("DSH event times survive a full seed and a tail-only watermark HIT (#6070)", async () => {
                const sid = "conv-dsh-time";
                const evening = Date.UTC(2026, 10, 9, 22, 39, 17, 160);
                const morning = evening + 8 * 60 * 60 * 1000;
                const headers = (pairs: [string, number][]) => ({
                    "x-bili-plugin": "dsh", "x-bili-plugin-purpose": "conversation", "x-bili-plugin-conversation": sid,
                    "x-bili-dsh-message-times": encodeURIComponent(JSON.stringify(pairs)),
                });
                upstreamTimeHeaders.length = 0;
                await post(seed, headers([[hostId(5), evening]]), { biliMsgIds: seed.map((_, i) => hostId(i)) });
                await settle(sid);
                assert.equal(idRows(sid)[5].ts, evening, "the full seed stores the event millisecond");
                logs.length = 0;
                await post([...seed, msg("user", 6)], {
                    ...headers([[hostId(5), morning], [hostId(6), morning + 321]]),
                    "x-bili-pf-count": "6", "x-bili-pf-tail-ids": `${hostId(5)},${hostId(6)}`,
                });
                await settle(sid);
                assert.ok(logs.some((l) => l.includes("fastpath HIT") && l.includes(sid)));
                const rows = idRows(sid);
                assert.equal(rows.length, 7);
                assert.ok(rows.every((r) => r.retired_at === null), "carried times must not retire the live prefix");
                assert.equal(rows[5].ts, evening, "an already minted time survives conflicting input");
                assert.deepEqual([rows[6].msg_id, rows[6].ts], [hostId(6), morning + 321]);
                assert.deepEqual(upstreamTimeHeaders, [undefined, undefined]);
            });
        } finally {
            srv.closeAllConnections?.();
            await close(srv);
            store.closeQuietly();
            await close(upstream);
        }
    } finally {
        setLogCapture(null);
        if (savedToggle === undefined) delete process.env.BILI_MESSAGE_TIMESTAMPS;
        else process.env.BILI_MESSAGE_TIMESTAMPS = savedToggle;
        if (savedWm === undefined) delete process.env.BILI_ROLLOUT_PLUGIN_FULL_RESEND_WATERMARK;
        else process.env.BILI_ROLLOUT_PLUGIN_FULL_RESEND_WATERMARK = savedWm;
        if (savedInc === undefined) delete process.env.BILI_ROLLOUT_PLUGIN_MSG_ID_INCREMENTAL;
        else process.env.BILI_ROLLOUT_PLUGIN_MSG_ID_INCREMENTAL = savedInc;
    }
});
