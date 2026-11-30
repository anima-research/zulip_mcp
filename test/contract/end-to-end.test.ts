import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  McplConnection,
  method,
  type ChannelDescriptor,
  type ChannelsIncomingParams,
  type ChannelsRegisterParams,
  type IncomingChannelMessage,
  type PushEventParams,
} from '@animalabs/mcpl-core';
import { contractEnv } from './env.ts';
import { apis, newStream, uniqueName, until } from './zulip.ts';

const env = contractEnv();
const { user, bot } = apis(env);
const BIN = join(import.meta.dirname, '../../build/index.js');

const GRANT = [
  'tools',
  'pushEvents',
  'channels.acknowledge',
  'channels.streaming',
  'channels.register',
  'channels.lifecycle',
  'channels.publish',
  'channels.incoming',
  'channels.typing',
  'contextHooks.beforeInference.inject.beforeUser',
];

interface Served {
  host: McplConnection;
  incoming: IncomingChannelMessage[];
  pushed: PushEventParams[];
  stop(): Promise<void>;
}

async function serve(extraEnv: NodeJS.ProcessEnv = {}): Promise<Served> {
  const stateDir = mkdtempSync(join(tmpdir(), 'zulip-contract-e2e-'));
  const child = spawn(process.execPath, [BIN, '--stdio'], {
    env: { ...process.env, ZULIP_STATE_DIR: stateDir, ...extraEnv },
    stdio: ['pipe', 'pipe', 'inherit'],
  });
  const exited = new Promise<number | null>((resolve) => child.once('exit', (code) => resolve(code)));
  const host = McplConnection.fromStreams(child.stdout, child.stdin);
  const incoming: IncomingChannelMessage[] = [];
  const pushed: PushEventParams[] = [];
  host.on('request', (req) => {
    if (req.method === method.CHANNELS_REGISTER || req.method === method.CHANNELS_CHANGED) {
      const p = req.params as ChannelsRegisterParams & { added?: ChannelDescriptor[] };
      host.sendResponse(req.id, { results: (p.channels ?? p.added ?? []).map((c) => ({ id: c.id, accepted: true })) });
    } else if (req.method === method.CHANNELS_INCOMING) {
      const p = req.params as ChannelsIncomingParams;
      incoming.push(...p.messages);
      host.sendResponse(req.id, { results: p.messages.map((m) => ({ messageId: m.messageId, accepted: true })) });
    } else if (req.method === method.PUSH_EVENT) {
      pushed.push(req.params as PushEventParams);
      host.sendResponse(req.id, { accepted: true });
    } else {
      host.sendError(req.id, -32601, `unexpected ${req.method}`);
    }
  });
  const stop = async () => {
    child.stdin.end();
    const code = await Promise.race([exited, new Promise<'timeout'>((r) => setTimeout(() => r('timeout'), 10_000))]);
    if (code === 'timeout') {
      child.kill('SIGKILL');
      await exited;
    }
    host.close();
    rmSync(stateDir, { recursive: true, force: true });
  };
  try {
    await host.sendRequest(method.INITIALIZE, {
      protocolVersion: '2025-03-26',
      capabilities: { experimental: { mcpl: { version: '0.5', channels: true } } },
      clientInfo: { name: 'contract-host', version: '0' },
    });
    host.sendNotification('notifications/initialized');
    await host.sendRequest(method.FEATURE_SETS_UPDATE, { effectiveCapabilities: GRANT });
  } catch (err) {
    await stop();
    throw err;
  }
  return { host, incoming, pushed, stop };
}

async function registered(host: McplConnection, channelId: string): Promise<void> {
  await until(async () => {
    const listed = (await host.sendRequest(method.CHANNELS_LIST)) as { channels: ChannelDescriptor[] };
    return listed.channels.some((c) => c.id === channelId) ? true : undefined;
  }, `${channelId} to be registered`);
}

test('end to end: a second user\'s message reaches the host, and the host\'s plain answer lands in its topic', async () => {
  const stream = await newStream(env, 'e2e');
  const topic = 'the question';
  const botId = await bot.myId();
  const { host, incoming, stop } = await serve();
  try {
    const channelId = `zulip:${stream}`;
    await registered(host, channelId);
    await host.sendRequest(method.CHANNELS_OPEN, { channelId, type: 'zulip', address: {} });

    const question = await user.ok('POST', 'messages', { type: 'stream', to: stream, topic, content: 'is anyone there?' });
    const arrived = await until(
      () => incoming.find((m) => m.messageId === String(question.id)),
      `message ${question.id} at the host`,
    );
    assert.equal(arrived.channelId, channelId);
    assert.equal(arrived.threadId, topic);
    assert.match((arrived.content[0] as { text: string }).text, /is anyone there\?/);

    const published = (await host.sendRequest(method.CHANNELS_PUBLISH, {
      conversationId: 'contract',
      channelId,
      content: [{ type: 'text', text: 'here, answering' }],
    })) as { delivered: boolean; messageId?: string };
    assert.equal(published.delivered, true);
    const answer = await user.message(published.messageId!);
    assert.equal(answer.sender_id, botId);
    assert.equal(answer.display_recipient, stream);
    assert.equal(answer.subject, topic, `the answer landed in topic ${JSON.stringify(answer.subject)}, not the question's`);
    assert.equal(answer.content, 'here, answering');
  } finally {
    await stop();
  }
});

test('end to end: on a closed channel, the host\'s plain answer to a pushed mention lands in the topic it was renamed to', async () => {
  const stream = await newStream(env, 'e2e-moved');
  const botId = await bot.myId();
  const botName = (await bot.ok('GET', 'users/me')).full_name as string;
  const { host, pushed, stop } = await serve();
  try {
    const channelId = `zulip:${stream}`;
    await registered(host, channelId);

    const question = await user.ok('POST', 'messages', { type: 'stream', to: stream, topic: 'before', content: `@**${botName}** is anyone there?` });
    await until(() => pushed.find((p) => p.origin.messageId === String(question.id)), `the mention ${question.id} pushed to the host`);
    await user.ok('PATCH', `messages/${question.id}`, { topic: 'after', propagate_mode: 'change_all' });
    assert.equal((await user.message(question.id)).subject, 'after', 'Zulip renamed the topic');
    await until(() => pushed.find((p) => String(p.origin.messageId).startsWith('move:')), 'the move pushed to the host');

    const published = (await host.sendRequest(method.CHANNELS_PUBLISH, {
      conversationId: 'contract',
      channelId,
      content: [{ type: 'text', text: 'here, after the rename' }],
    })) as { delivered: boolean; messageId?: string };
    assert.equal(published.delivered, true);
    const answer = await user.message(published.messageId!);
    assert.equal(answer.sender_id, botId);
    assert.equal(answer.subject, 'after', `the answer landed in topic ${JSON.stringify(answer.subject)}, not the one its question was renamed to`);
  } finally {
    await stop();
  }
});

test('end to end: on a closed channel, after the bot\'s own move_messages rename, the host\'s plain answer lands in the new topic, and no moved line reaches the host', async () => {
  const stream = await newStream(env, 'e2e-tool-moved');
  const botName = (await bot.ok('GET', 'users/me')).full_name as string;
  const { host, pushed, stop } = await serve();
  try {
    const channelId = `zulip:${stream}`;
    await registered(host, channelId);

    const question = await user.ok('POST', 'messages', { type: 'stream', to: stream, topic: 'before', content: `@**${botName}** is anyone there?` });
    await until(() => pushed.find((p) => p.origin.messageId === String(question.id)), `the mention ${question.id} pushed to the host`);
    const called = (await host.sendRequest('tools/call', { name: 'move_messages', arguments: { message_id: question.id, topic: 'after', scope: 'all' } })) as {
      isError?: boolean;
      content: { text: string }[];
    };
    assert.notEqual(called.isError, true, called.content[0]?.text);
    assert.equal(JSON.parse(called.content[0].text).topic, 'after');
    await user.ok('PATCH', `messages/${question.id}`, { content: `@**${botName}** is anyone there? (edited)` });
    await until(() => pushed.find((p) => String(p.origin.messageId).startsWith(`edit:${question.id}:`)), 'the edit after the move pushed to the host');

    const published = (await host.sendRequest(method.CHANNELS_PUBLISH, {
      conversationId: 'contract',
      channelId,
      content: [{ type: 'text', text: 'here, after the bot moved it' }],
    })) as { delivered: boolean; messageId?: string };
    assert.equal(published.delivered, true);
    assert.equal((await user.message(published.messageId!)).subject, 'after', 'the answer follows the bot\'s own rename');
    assert.deepEqual(pushed.filter((p) => String(p.origin.messageId).startsWith('move:')).map((p) => p.origin.messageId), [], 'no moved line for the bot\'s own move');
  } finally {
    await stop();
  }
});

for (const mode of ['compat', 'strict']) {
  test(`${mode} public tool contract: tagged receipt, reaction, edit link and foreign refusal`, async () => {
    const stream = await newStream(env, 'realm-ids');
    const { host, stop } = await serve({ ZULIP_ID_MODE: mode, ZULIP_REALM_TAG: 'contract' });
    const call = async (name: string, args: Record<string, unknown>) =>
      await host.sendRequest('tools/call', { name, arguments: args }) as { isError?: boolean; content: { text: string }[] };
    try {
      const sent = await call('send_message', { type: 'stream', to: stream, topic: 'tagged', content: 'tagged receipt' });
      assert.notEqual(sent.isError, true);
      const receipt = JSON.parse(sent.content[0].text);
      assert.match(receipt.id, /^contract:[0-9]+$/);
      const id = Number(receipt.id.split(':')[1]);
      const reaction = await call('add_reaction', { message_id: receipt.id, emoji_name: 'eyes' });
      assert.notEqual(reaction.isError, true, JSON.stringify(reaction));
      const edited = await call('edit_message', { message_id: receipt.id, content: `see [[msg:${receipt.id}]]` });
      assert.notEqual(edited.isError, true, JSON.stringify(edited));
      const before = await bot.message(id);
      assert.ok(before.content.includes(`/near/${id}`), before.content);
      const read = await bot.ok('GET', `messages/${id}`);
      assert.ok(read.message.reactions.some((r: any) => r.emoji_name === 'eyes'));
      for (const name of ['add_reaction', 'edit_message']) {
        const refused = await call(name, { message_id: `foreign:${id}`, emoji_name: 'warning', content: 'must not write' });
        assert.equal(refused.isError, true);
        assert.match(refused.content[0].text, /differs.*Nothing was written/);
      }
      const after = await bot.ok('GET', `messages/${id}`, { apply_markdown: false });
      assert.equal(after.message.content, before.content, 'foreign edit never wrote');
      assert.ok(!after.message.reactions.some((r: any) => r.emoji_name === 'warning'), 'foreign reaction never wrote');
    } finally { await stop(); }
  });
}

test('end to end: on a closed channel, an edit that adds the bot\'s mention to a plain message reaches the host as the message itself when the bot is subscribed, and the next edit as a line; when the bot isn\'t subscribed, Zulip sends the bot no event for it', async () => {
  const subscribed = await newStream(env, 'e2e-mention-added');
  const unsubscribed = uniqueName('e2e-mention-added-unsubscribed');
  await user.ok('POST', 'users/me/subscriptions', { subscriptions: [{ name: unsubscribed }], principals: [await user.myId()] });
  const botName = (await bot.ok('GET', 'users/me')).full_name as string;
  const { host, pushed, stop } = await serve();
  const idOf = (p: PushEventParams) => String((p.origin as { messageId?: unknown }).messageId);
  const about = (id: number) => pushed.filter((p) => idOf(p) === String(id) || idOf(p).startsWith(`edit:${id}:`));
  let queueId: string | null = null;
  try {
    const channelId = `zulip:${subscribed}`;
    await registered(host, channelId);
    await registered(host, `zulip:${unsubscribed}`);
    await host.sendRequest(method.CHANNELS_OPEN, { channelId, type: 'zulip', address: {} });
    await host.sendRequest(method.CHANNELS_CLOSE, { channelId });

    const plain = await user.ok('POST', 'messages', { type: 'stream', to: subscribed, topic: 'deploys', content: 'ship it' });
    await until(async () => {
      const missed = (await host.sendRequest('tools/call', { name: 'channel_missed', arguments: { channel: channelId } })) as { content: { text: string }[] };
      return JSON.parse(missed.content[0].text).talliedThroughMessageId === plain.id ? true : undefined;
    }, `message ${plain.id} let go on the closed channel`);
    await user.ok('PATCH', `messages/${plain.id}`, { content: `@**${botName}** ship it` });
    const edit = await until(() => about(plain.id)[0], `the edit of ${plain.id} pushed to the host`);
    assert.equal(idOf(edit), String(plain.id), 'the message itself, and not a line about it');
    assert.deepEqual(edit.tags, ['chat:mention', 'chat:from-human']);
    assert.match(edit.eventId, new RegExp(`^zulip_edit_${plain.id}_`));
    assert.equal('change' in (edit.origin as object), false);
    assert.match((edit.payload.content[0] as { text: string }).text, /ship it \(edited\)$/);
    await user.ok('PATCH', `messages/${plain.id}`, { content: `@**${botName}** ship it today` });
    const second = await until(() => about(plain.id)[1], `the second edit of ${plain.id} pushed to the host`);
    assert.match(idOf(second), new RegExp(`^edit:${plain.id}:`), 'the next edit is a line about the message');

    const queue = await bot.ok('POST', 'register', {
      event_types: ['message', 'update_message'],
      all_public_streams: true,
      apply_markdown: false,
      client_capabilities: { notification_settings_null: false, bulk_message_deletion: true },
    });
    queueId = queue.queue_id;
    const unseen = await user.ok('POST', 'messages', { type: 'stream', to: unsubscribed, topic: 'deploys', content: 'ship it' });
    await user.ok('PATCH', `messages/${unseen.id}`, { content: `@**${botName}** ship it` });
    const later = await user.ok('POST', 'messages', { type: 'stream', to: unsubscribed, topic: 'deploys', content: `@**${botName}** still there?` });
    const events: { id: number; type: string; message_id?: number; message?: { id: number } }[] = [];
    let lastEventId: number = queue.last_event_id;
    await until(async () => {
      const got = await bot.ok('GET', 'events', { queue_id: queue.queue_id, last_event_id: lastEventId, dont_block: true });
      for (const e of got.events) {
        lastEventId = Math.max(lastEventId, e.id);
        events.push(e);
      }
      return events.some((e) => e.type === 'message' && e.message?.id === later.id) ? true : undefined;
    }, `the later mention ${later.id} in the bot's own event queue`);
    assert.ok(events.some((e) => e.type === 'message' && e.message?.id === unseen.id), 'the bot\'s queue has the plain message');
    assert.deepEqual(events.filter((e) => e.type === 'update_message' && e.message_id === unseen.id), [], 'Zulip sends no event for the edit that adds the mention');
    await until(() => pushed.find((p) => idOf(p) === String(later.id)), `the later mention ${later.id} pushed to the host`);
    assert.deepEqual(about(unseen.id), [], 'and the host gets nothing for it');
  } finally {
    if (queueId !== null) await bot.call('DELETE', 'events', { queue_id: queueId });
    await stop();
  }
});
