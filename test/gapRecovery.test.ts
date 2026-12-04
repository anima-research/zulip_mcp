import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { IncomingChannelMessage } from '@animalabs/mcpl-core';
import { ZulipEventLoop, type ZulipEventMessage } from '../src/platforms/zulip-events.ts';
import type { PlatformSystemEvent } from '../src/platforms/adapter.ts';
import { ZulipNoAnswer } from '../src/zulip-api.ts';
import { DeliveryState, renderMissedBlock, selectMissed, viewOf } from '../src/delivery.ts';
import { StreamDirectory } from '../src/stream-directory.ts';
import { streamKey } from '../src/channel-key.ts';
import { standInApi } from './zulip-stand-in.ts';

function directoryOf(streams: Record<number, string> = {}): StreamDirectory {
  const directory = new StreamDirectory();
  directory.registration(Object.entries(streams).map(([id, name]) => ({ stream_id: Number(id), name })));
  return directory;
}

function makeZulipEventMsg(id: number, content: string, timestamp = 1_710_000_000 + id): ZulipEventMessage {
  return {
    id,
    sender_id: 7,
    sender_full_name: 'Alice',
    sender_email: 'alice@example.com',
    display_recipient: 'general',
    subject: 'ops',
    content,
    timestamp,
    type: 'stream',
    stream_id: 1,
  };
}

function makeIncoming(id: number, text: string, opts: { mentioned?: boolean; isDM?: boolean } = {}): IncomingChannelMessage {
  return {
    channelId: opts.isDM ? 'zulip:dm:7' : 'zulip:general',
    messageId: String(id),
    threadId: 'ops',
    author: { id: '7', name: 'Alice' },
    timestamp: new Date(1_710_000_000_000 + id * 1000).toISOString(),
    content: [{ type: 'text', text }],
    tags: [],
    metadata: { topic: 'ops', mentioned: opts.mentioned === true, isDM: opts.isDM === true },
  };
}

test('BAD_EVENT_QUEUE_ID preserves pendingGap across transient re-registration failures until a new queue is registered', async () => {
  const systemEvents: PlatformSystemEvent[] = [];
  const delivered: number[] = [];
  const sleeps: number[] = [];
  let registerCalls = 0;
  let eventPolls = 0;

  const loop = new ZulipEventLoop({ sleep: async (ms) => { sleeps.push(ms); } });
  const originalErr = console.error;
  console.error = () => {};
  try {
    const api = standInApi({
      'POST /register': async () => {
        registerCalls++;
        if (registerCalls === 1) return { queue_id: 'q1', last_event_id: -1 };
        if (registerCalls === 2) {
          throw new ZulipNoAnswer('network', 'POST', '/register', false, 'ECONNRESET during register');
        }
        if (registerCalls === 3) {
          return { result: 'error', code: 'RATE_LIMIT_HIT', msg: 'API usage exceeded rate limit' };
        }
        return { queue_id: 'q2', last_event_id: 100 };
      },
      'GET /events': async (params: { queue_id: string; last_event_id: number }) => {
        eventPolls++;
        if (eventPolls === 1) {
          assert.equal(params.queue_id, 'q1');
          return {
            events: [
              { id: 1, type: 'message', flags: [], message: makeZulipEventMsg(500, 'before gap', 1_710_000_500) },
            ],
          };
        }
        if (eventPolls === 2) {
          assert.equal(params.queue_id, 'q1');
          return { result: 'error', code: 'BAD_EVENT_QUEUE_ID', msg: 'Bad event queue ID: q1' };
        }
        assert.equal(params.queue_id, 'q2');
        if (eventPolls === 3) {
          assert.equal(params.last_event_id, 100);
          return {
            events: [
              { id: 101, type: 'message', flags: [], message: makeZulipEventMsg(505, 'after gap', 1_710_000_505) },
            ],
          };
        }
        assert.equal(params.last_event_id, 101);
        loop.stop();
        return { events: [] };
      },
    }).api;

    await loop.start(
      api,
      (_stream, msg) => { delivered.push(msg.id); },
      (ev) => { systemEvents.push(ev); },
    );
  } finally {
    console.error = originalErr;
  }

  assert.equal(registerCalls, 4, 'initial register + 2 failed retries + successful re-register');
  assert.deepEqual(sleeps, [5000, 5000]);
  assert.deepEqual(delivered, [500, 505]);

  const gaps = systemEvents.filter((e) => e.kind === 'gap');
  assert.equal(gaps.length, 1);
  assert.equal(gaps[0].metadata?.expiredQueueId, 'q1');
  assert.equal(gaps[0].metadata?.newQueueId, 'q2');
  assert.equal(gaps[0].metadata?.lastMessageId, 500);
  assert.equal(gaps[0].metadata?.lastMessageTimestamp, 1_710_000_500);
});

test('BAD_EVENT_QUEUE_ID before any message, back-to-back expirations, and non-finite timestamp all emit clean gap markers', async () => {
  const systemEvents: PlatformSystemEvent[] = [];
  let registerCalls = 0;
  let eventPolls = 0;

  const loop = new ZulipEventLoop({ sleep: async () => {} });
  const originalErr = console.error;
  console.error = () => {};
  try {
    const api = standInApi({
      'POST /register': async () => {
        registerCalls++;
        return { queue_id: `q${registerCalls}`, last_event_id: -1 };
      },
      'GET /events': async () => {
        eventPolls++;
        // 1) Queue expires before any message ever arrived
        if (eventPolls === 1) return { result: 'error', code: 'BAD_EVENT_QUEUE_ID', msg: 'expired q1' };
        // 2) Deliver a message with a non-finite timestamp, then expire twice back-to-back
        if (eventPolls === 2) {
          return {
            events: [{ id: 1, type: 'message', flags: [], message: makeZulipEventMsg(42, 'weird ts', Number.NaN) }],
          };
        }
        if (eventPolls === 3) return { result: 'error', code: 'BAD_EVENT_QUEUE_ID', msg: 'expired q2' };
        if (eventPolls === 4) return { result: 'error', code: 'BAD_EVENT_QUEUE_ID', msg: 'expired q3' };
        loop.stop();
        return { events: [] };
      },
    }).api;

    await loop.start(api, () => {}, (ev) => { systemEvents.push(ev); });
  } finally {
    console.error = originalErr;
  }

  const gaps = systemEvents.filter((e) => e.kind === 'gap');
  assert.equal(gaps.length, 3);

  // First gap: no message yet
  assert.equal(gaps[0].metadata?.expiredQueueId, 'q1');
  assert.equal(gaps[0].metadata?.newQueueId, 'q2');
  assert.equal(gaps[0].metadata?.lastMessageId, null);
  assert.match(gaps[0].text, /since the last delivered message/);

  // Second gap: anchored at message 42, non-finite timestamp does not throw RangeError
  assert.equal(gaps[1].metadata?.expiredQueueId, 'q2');
  assert.equal(gaps[1].metadata?.newQueueId, 'q3');
  assert.equal(gaps[1].metadata?.lastMessageId, 42);
  assert.match(gaps[1].text, /after message id 42 and before re-registration/);

  // Third gap: back-to-back expiry with no intervening messages stays anchored at 42
  assert.equal(gaps[2].metadata?.expiredQueueId, 'q3');
  assert.equal(gaps[2].metadata?.newQueueId, 'q4');
  assert.equal(gaps[2].metadata?.lastMessageId, 42);
});

test('BAD_EVENT_QUEUE_ID after degraded poll failures emits degraded -> gap -> recovered in order', async () => {
  const systemEvents: PlatformSystemEvent[] = [];
  let registerCalls = 0;
  let polls = 0;
  const loop = new ZulipEventLoop({ sleep: async () => {}, degradedThreshold: 2 });
  const originalErr = console.error;
  console.error = () => {};
  try {
    const api = standInApi({
      'POST /register': async () => {
        registerCalls++;
        return { queue_id: `q${registerCalls}`, last_event_id: -1 };
      },
      'GET /events': async () => {
        polls++;
        if (polls <= 2) {
          throw new ZulipNoAnswer('not-json', 'GET', '/events', false, 'HTTP 502', 502);
        }
        if (polls === 3) {
          return { result: 'error', code: 'BAD_EVENT_QUEUE_ID', msg: 'expired after outage' };
        }
        loop.stop();
        return { events: [] };
      },
    }).api;

    await loop.start(api, () => {}, (ev) => { systemEvents.push(ev); });
  } finally {
    console.error = originalErr;
  }

  assert.deepEqual(
    systemEvents.map((e) => e.kind),
    ['degraded', 'gap', 'recovered'],
  );
  assert.equal(systemEvents[2].metadata?.recoveredAfter, 2);
});

test('end-to-end BAD_EVENT_QUEUE_ID catch-up gap recovery advances DeliveryState without losing or duplicating messages', async () => {
  const GENERAL = streamKey(1);
  const state = new DeliveryState(null, 'gap-sim', directoryOf({ 1: 'general' }));
  state.markOpen(GENERAL);

  // Simulated Zulip server history store (messages 1..7)
  const zulipHistory = [
    makeIncoming(1, 'm1'),
    makeIncoming(2, 'm2'),
    makeIncoming(3, 'm3'),
    makeIncoming(4, 'gap ambient 4'),
    makeIncoming(5, 'gap mention 5', { mentioned: true }),
    makeIncoming(6, 'gap ambient 6'),
    makeIncoming(7, 'live after reconnect'),
  ];

  // Live queue delivers 1..3, then expires (4..6 missed during outage), then new queue delivers 7
  let registerCalls = 0;
  let polls = 0;
  const deliveredBlocks: string[] = [];
  const deliveredLive: number[] = [];

  const loop = new ZulipEventLoop({ sleep: async () => {} });
  const originalErr = console.error;
  console.error = () => {};
  try {
    const api = standInApi({
      'POST /register': async () => {
        registerCalls++;
        return { queue_id: `q${registerCalls}`, last_event_id: -1 };
      },
      'GET /events': async () => {
        polls++;
        if (polls === 1) {
          return {
            events: [1, 2, 3].map((id) => ({
              id,
              type: 'message',
              flags: [],
              message: makeZulipEventMsg(id, `m${id}`),
            })),
          };
        }
        if (polls === 2) {
          return { result: 'error', code: 'BAD_EVENT_QUEUE_ID', msg: 'Bad event queue ID: q1' };
        }
        if (polls === 3) {
          return {
            events: [{ id: 1, type: 'message', flags: [], message: makeZulipEventMsg(7, 'live after reconnect') }],
          };
        }
        loop.stop();
        return { events: [] };
      },
    }).api;

    await loop.start(
      api,
      (_stream, msg) => {
        state.hold(GENERAL, msg.id, 'queued');
        deliveredLive.push(msg.id);
        state.release(GENERAL, msg.id);
        state.advance(GENERAL, msg.id);
      },
      (event) => {
        if (event.kind !== 'gap') return;
        // On gap, fetch (watermark, +inf) — here messages 4..6 were missed before live message 7 arrives
        const watermark = state.watermark(GENERAL) ?? 0;
        assert.equal(watermark, 3);
        const hole = zulipHistory.filter((m) => Number(m.messageId) > watermark && Number(m.messageId) < 7);
        const views = hole.map(viewOf);
        const selected = selectMissed(views, { keepAll: state.wasOpen(GENERAL), vicinity: 2 });
        assert.deepEqual(selected.map((v) => v.id), [4, 5, 6]);
        const rendered = renderMissedBlock(selected, {
          streamName: 'general',
          channelId: 'zulip:general',
          reason: 'backscroll',
          count: selected.length,
          formatTime: () => '12:00',
        });
        deliveredBlocks.push(rendered.text);
        // Simulate host refusing first catch-up attempt, holding 4..6, then replaying on clearReplayed
        for (const v of selected) state.hold(GENERAL, v.id, 'queued');
        state.refuse(GENERAL, watermark, 6);
        assert.equal(state.watermark(GENERAL), 3, 'watermark must stay below refused gap messages');
        assert.deepEqual(state.heldIds(GENERAL, { replayable: true }), [4, 5, 6]);
        state.markReplayed(GENERAL, [4, 5, 6]);
        assert.deepEqual(state.heldIds(GENERAL, { replayable: true }), []);
        state.clearReplayed(GENERAL);
        assert.deepEqual(state.heldIds(GENERAL, { replayable: true }), [4, 5, 6]);
        // Retry succeeds: advanceThrough releases 4..6 and advances watermark to 6
        assert.equal(state.advanceThrough(GENERAL, 6, watermark), true);
        assert.equal(state.watermark(GENERAL), 6);
        assert.deepEqual(state.heldIds(GENERAL), []);
      },
    );
  } finally {
    console.error = originalErr;
  }

  assert.equal(deliveredBlocks.length, 1);
  assert.match(deliveredBlocks[0], /id=4\]/);
  assert.match(deliveredBlocks[0], /id=5\].*\(mention\): gap mention 5/);
  assert.match(deliveredBlocks[0], /id=6\]/);
  assert.deepEqual(deliveredLive, [1, 2, 3, 7]);
  assert.equal(state.watermark(GENERAL), 7);
});

test('backfillMissed deduplicates and ignores messages at or below talliedThrough during overlapping gap catch-up', () => {
  const DEV = streamKey(2);
  const state = new DeliveryState(null, 'gap-backfill', directoryOf({ 2: 'dev' }));
  state.advance(DEV, 100);
  state.markOpen(DEV);
  state.markClosed(DEV);

  // Live event arrives on new queue while gap backfill is in flight
  assert.equal(state.countMissed(DEV, { id: 101, text: 'hello' }), true);
  assert.deepEqual(state.tally(DEV), { anchorId: 100, talliedThrough: 101, messages: 1, characters: 5 });

  // Overlapping backfill arrives containing already-tallied 100 & 101, plus duplicate 102 and new 103
  state.backfillMissed(
    DEV,
    [
      { id: 100, text: 'at-anchor' },
      { id: 101, text: 'hello' },
      { id: 102, text: 'abc' },
      { id: 102, text: 'abc' },
      { id: 103, text: 'de' },
    ],
    104,
  );
  assert.deepEqual(state.tally(DEV), {
    anchorId: 100,
    talliedThrough: 104,
    messages: 3, // 101 (live) + 102 + 103 (no double count of 100, 101, or duplicate 102)
    characters: 5 + 3 + 2,
  });

  // Subsequent backfill with an older scannedThrough never retreats talliedThrough
  state.backfillMissed(DEV, [{ id: 104, text: 'already-scanned' }], 102);
  assert.deepEqual(state.tally(DEV), {
    anchorId: 100,
    talliedThrough: 104,
    messages: 3,
    characters: 10,
  });
});

test('watermark 0 written by watermarkBelowHolds for floor=1 survives persistence across restart', () => {
  const dir = mkdtempSync(join(tmpdir(), 'zulip-delivery-zero-'));
  try {
    const GENERAL = streamKey(1);
    const a = new DeliveryState(dir, 'zero', directoryOf({ 1: 'general' }));
    // Very first message (id=1) fails delivery -> watermarkBelowHolds writes watermark 0
    a.hold(GENERAL, 1, 'failed');
    assert.equal(a.watermark(GENERAL), 0);
    a.save();

    // Restart must preserve watermark 0 so catch-up fetches messages after id 0 (including id 1)
    const b = new DeliveryState(dir, 'zero', new StreamDirectory());
    assert.equal(b.watermark(GENERAL), 0);
    assert.deepEqual(b.watermarkedChannels(), [GENERAL]);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('DeliveryState floor/hold maintains watermark < floor invariant across out-of-order holds and releases', () => {
  const GENERAL = streamKey(1);
  const state = new DeliveryState(null, 'prop-holds', directoryOf({ 1: 'general' }));
  state.advance(GENERAL, 10);

  // Hold out-of-order messages while advancing reached past them
  const ids = [15, 12, 18, 11, 20, 14, 13, 19, 16, 17];
  for (const id of ids) {
    state.hold(GENERAL, id, id % 2 === 0 ? 'failed' : 'queued');
  }
  state.advance(GENERAL, 25);
  assert.equal(state.floor(GENERAL), 11);
  assert.equal(state.watermark(GENERAL), 10, 'pinned strictly below lowest held id 11');

  // Release in arbitrary order and verify watermark lifts only to (newFloor - 1)
  const releaseOrder = [12, 11, 15, 13, 14, 18, 16, 17, 20, 19];
  const remaining = new Set(ids);
  for (const id of releaseOrder) {
    remaining.delete(id);
    state.release(GENERAL, id);
    const expectedFloor = remaining.size === 0 ? undefined : Math.min(...remaining);
    const expectedWatermark = expectedFloor === undefined ? 25 : expectedFloor - 1;
    assert.equal(state.floor(GENERAL), expectedFloor);
    assert.equal(state.watermark(GENERAL), expectedWatermark);
  }
});
