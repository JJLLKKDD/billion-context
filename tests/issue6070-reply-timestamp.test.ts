/**
 * #6070: the previous turn's assistant reply was re-stamped with the CURRENT
 * turn's time when it first appeared in the next turn's inbound history.
 *
 * Root cause: the reply is captured at turn-final by handoff-response.ts
 * save() into metadata.handoffReply — but the reply's REF is minted by the
 * kernel only when a request presents it (#6953), so at capture time the
 * reply has no ref and no ts. On the next turn the client re-sends the reply
 * (its first appearance in the inbound history); the kernel's stamp node
 * finds it in neither tsStamps nor byRaw and mints Date.now() of the LATER
 * turn — re-stamping the old reply to the current turn's time.
 *
 * Fix (host-side, two parts):
 *  1. handoff-response.ts save() stamps the reply with its OWN turn's
 *     Date.now() at capture (serializeForStore strips ts from the content
 *     hash, so the row's identity/join key is unchanged).
 *  2. snapshot-render.ts maybeSnapshotView attaches the stash row's ts to the
 *     re-sent reply's message object (the kernel's stamp node then uses the
 *     carried value via the no-hwm-gate path, so the correct time lands on
 *     the FIRST turn the reply appears — no one-turn delay, no cache break).
 *
 * Priority pinned here: a ts the host already carried on the re-sent reply
 * (m.ts set) WINS — the injection only fills ts===undefined, so the host
 * time is never clobbered by the capture time.
 */

import assert from "node:assert/strict";
import { mkdtempSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import type { BiliMessage } from "acp-kernel/wire";
import { openaiToCore } from "acp-kernel/wire";
import { applyMsgIdPin, applyWireMsgIdPin, validateWireMsgIds, wirePinGroups } from "../src/msgid-pin.ts";
import { createSession, type Session } from "../src/session.ts";
import { createHandoffReply } from "../src/server/handoff-response.ts";
import { maybeSnapshotView } from "../src/server/snapshot-render.ts";

process.env.NODE_ENV = "test";
process.env.BILI_PERSIST_ZSTD = "0";
// legacy is enough: the injection lives in the maybeSnapshotView wrapper and
// runs on every return path (live / legacy / shadow / plugin), so the D-lane
// need not be armed for this test.
process.env.BILI_STORAGE_UNIFIED = "legacy";
process.env.BILI_CONFIG_FILE = path.join(mkdtempSync(path.join(tmpdir(), "bili-6070-hermetic-")), "no-config.json");

function convo(wireMsgs: Array<{ role: "user" | "assistant"; content: string }>): BiliMessage[] {
    return openaiToCore({ messages: wireMsgs }).msgs as unknown as BiliMessage[];
}

function stashRows(session: Session): Array<{ msgId: string; ts?: number }> {
    return (session.metadata.handoffReply as { rows?: Array<{ msgId: string; ts?: number }> } | undefined)?.rows ?? [];
}

function withReply(session: Session, text: string): void {
    session.stats.requests = 1;
    const reply = createHandoffReply(session);
    reply.append("0", "text", text);
    reply.save();
}

test("#6070: the stash row carries the reply's own turn time at capture", () => {
    const session = createSession("ts-6070-capture");
    session.lastMessages = convo([{ role: "user", content: "turn N question" }]);
    withReply(session, "turn N reply");
    const rows = stashRows(session);
    assert.equal(rows.length, 1, "the reply must be stashed for the DB");
    assert.equal(typeof rows[0].ts, "number", "the stash row must carry a numeric ts (#6070)");
});

test("#6070: the re-sent reply gets the stash's ts (its own turn), not the current turn's Date.now()", () => {
    const session = createSession("ts-6070-resend");
    const userN = convo([{ role: "user", content: "turn N question" }]);
    session.lastMessages = userN;
    withReply(session, "turn N reply");
    const rows = stashRows(session);
    const stashTs = rows[0].ts;
    assert.equal(typeof stashTs, "number", "precondition: the stash row carries a ts");

    // Turn N+1: the client re-sends [userN, reply, userN+1]. The reply has no ts.
    const replyCore = convo([{ role: "assistant", content: "turn N reply" }])[0];
    const userN1 = convo([{ role: "user", content: "turn N+1 question" }])[0];
    const reSend: BiliMessage[] = [...userN, replyCore, userN1];
    assert.equal(reSend[1].ts, undefined, "the re-sent reply must have no ts from the codec");

    const view = maybeSnapshotView(session, reSend, { sessionId: session.id });
    const replyInView = view.find((m) => m.id === replyCore.id);
    assert.ok(replyInView, "the re-sent reply must be in the view");
    assert.equal(replyInView.ts, stashTs, "the re-sent reply must get the stash's ts (its own turn's time)");
});

test("#6070: a host-carried ts on the re-sent reply wins — the injection never clobbers it", () => {
    const session = createSession("ts-6070-hostwins");
    const userN = convo([{ role: "user", content: "turn N question" }]);
    session.lastMessages = userN;
    withReply(session, "turn N reply");
    const rows = stashRows(session);

    // Simulate the DSH host patch: the re-sent reply carries its own host time.
    const replyCore = convo([{ role: "assistant", content: "turn N reply" }])[0];
    const hostTs = 1794235156294; // a value distinct from the capture-time Date.now()
    replyCore.ts = hostTs;
    const userN1 = convo([{ role: "user", content: "turn N+1 question" }])[0];
    const reSend: BiliMessage[] = [...userN, replyCore, userN1];

    const view = maybeSnapshotView(session, reSend, { sessionId: session.id });
    const replyInView = view.find((m) => m.id === replyCore.id)!;
    assert.equal(replyInView.ts, hostTs, "a host-carried ts must win — the injection must not clobber it");
    assert.notEqual(replyInView.ts, rows[0].ts, "the host ts (not the capture ts) must be used");
});

test("#6070: captured split reply dates only the new sibling of a validated wire id", () => {
    const session = createSession("ts-6070-split");
    const question = { role: "user" as const, content: "evening question" };
    session.lastMessages = applyMsgIdPin(convo([question]), ["u1"]);
    session.stats.requests = 1;
    const capture = createHandoffReply(session, undefined, "openai");
    capture.append("0", "text", "checking");
    capture.tool("1", "read", "call-id", '{"file":"example"}');
    capture.save();
    const expected = stashRows(session)[1].ts;
    assert.equal(typeof expected, "number");

    // A legacy ref exists for the text part, but it has no stored time.
    session.state.messageRefs.byRaw.reply = "m00002";
    session.state.messageRefs.byRef.m00002 = "reply";
    session.stats.requests++;
    const { msgs: decoded } = openaiToCore({ messages: [question, {
        role: "assistant", content: "checking", tool_calls: [{
            id: "call-id", type: "function", function: { name: "read", arguments: '{"file":"example"}' },
        }],
    }] });
    const groups = wirePinGroups(decoded);
    assert.ok(groups?.split);
    const checked = validateWireMsgIds(["u1", "reply"], groups);
    assert.ok(checked.ok);
    const pinned = applyWireMsgIdPin(decoded, groups, checked.ids);
    const view = maybeSnapshotView(session, pinned, { sessionId: session.id, pluginMode: true, replyPin: { decoded, pinned } });
    assert.deepEqual(view.map(m => [m.id, m.ts]), [["u1", undefined], ["reply", undefined], ["reply#p1", expected]]);
});

test("#6070: a missing anchor, stale capture or intervening turn cannot date an unrelated reply", () => {
    const session = createSession("ts-6070-unmatched");
    const question = { role: "user" as const, content: "evening question" };
    const answer = { role: "assistant" as const, content: "ok" };
    session.lastMessages = applyMsgIdPin(convo([question]), ["u1"]);
    withReply(session, answer.content);
    const hash = stashRows(session)[0].msgId;
    for (const [request, preceding, extra] of [[2, "other-user", false], [3, "u1", false], [2, "u1", true]] as const) {
        session.stats.requests = request;
        const decoded = convo([question, ...(extra ? [{ ...question, content: "another question" }] : []), answer]);
        // Even a valid host id spelled exactly like the captured hash is not proof.
        const pinned = applyMsgIdPin(decoded, [preceding, ...(extra ? ["other-user"] : []), hash]);
        const view = maybeSnapshotView(session, pinned, { sessionId: session.id, pluginMode: true, replyPin: { decoded, pinned } });
        assert.equal(view.at(-1)?.ts, undefined);
    }
});
