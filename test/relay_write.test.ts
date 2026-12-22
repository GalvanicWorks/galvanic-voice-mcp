// WP-C6: the relay transport's write session (read() with `session`):
// publish with the built QoS and retain, REST writes with the app's headers,
// and the live messages after the barrier.
//
// Author: Piero Zucchelli

import assert from 'node:assert/strict';
import { beforeEach, test } from 'node:test';

import type { SessionIo } from '../src/transport/relay.js';
import { BOAT, type Harness, harness, masterStatus, noAbort, signIn } from './helpers/harness.js';

let h: Harness;

beforeEach(async () => {
  h = await harness();
  assert.deepEqual(await signIn(h), { signed_in: true });
  masterStatus(h, 'gw-gv-2622-0002', { app_requires: { signed_writes: 1 } });
});

async function session<T>(filters: string[], f: (io: SessionIo) => Promise<T>) {
  const g = await h.session.gate();
  if (!g.ok) throw new Error('gate');
  return h.session.transport.read(g.boat, g.jwt, { filters, signal: noAbort(), session: f });
}

test('RW1 publish carries the topic, bytes, QoS and retain as built; the Voices seen carry their /status', async (t) => {
  t.after(() => h.stop());
  const r = await session([], async (io) => {
    assert.equal(io.masterId, 'gw-gv-2622-0002');
    const v = io.voices().get('gw-gv-2622-0002');
    assert.equal(v?.retained, true);
    assert.deepEqual(v?.status['app_requires'], { signed_writes: 1 });
    assert.ok(io.connectGeneration >= 1);
    const a = await io.publish('gw/v1/config/fleet', Buffer.from('{"version":3}'), { qos: 1, retain: true });
    const b = await io.publish('gw/v1/commissioning/buzz', Buffer.from('{"mac":"x"}'), { qos: 0, retain: false });
    const c = await io.publish('gw/v1/crew/remove', Buffer.from('{"id":"c\u0001"}'), { qos: 2, retain: false });
    return [a, b, c];
  });
  assert.equal(r.ok, true);
  if (!r.ok) return;
  assert.deepEqual(r.rest, [{ ok: true }, { ok: true }, { ok: true }]);
  assert.deepEqual(
    h.relay.broker.published.map((p) => [p.topic, p.payload.toString('utf8'), p.qos, p.retain]),
    [
      ['gw/v1/config/fleet', '{"version":3}', 1, true],
      ['gw/v1/commissioning/buzz', '{"mac":"x"}', 0, false],
      ['gw/v1/crew/remove', '{"id":"c\u0001"}', 2, false],
    ],
  );
});

test('RW2 REST write: method, /device/<voice><path>?query, the body bytes, Authorization + Content-Type + X-GW-Auth only', async (t) => {
  t.after(() => h.stop());
  h.relay.deviceReplies.set('/device/gw-gv-2622-0002/api/v1/log-notes', { status: 201, body: '{"id":7}' });
  h.relay.deviceReplies.set('/device/gw-gv-2622-0002/api/v1/log-notes/7', {
    status: 403,
    body: '{"door":"rest_log_notes","reason":"counter","kid":"k","ctr":3,"hw":9,"shadow":false}',
  });
  const r = await session([], async (io) => {
    const a = await io.write({ method: 'POST', voiceId: 'gw-gv-2622-0002', path: '/api/v1/log-notes', query: null, body: Buffer.from('{"m":"é"}'), auth: 'sig' });
    const b = await io.write({ method: 'DELETE', voiceId: 'gw-gv-2622-0002', path: '/api/v1/log-notes/7', query: 'x=1', body: null, auth: null });
    return [a, b];
  });
  assert.equal(r.ok, true);
  if (!r.ok) return;
  assert.deepEqual(r.rest?.[0], { ok: true, status: 201, body: { id: 7 } });
  assert.equal(r.rest?.[1]?.ok, false);
  assert.equal((r.rest?.[1] as { kind: string }).kind, 'http', 'a Voice refusal is not a relay word');
  assert.notEqual(h.session.transport.thirdPartyApps(BOAT), 'off');
  const [post, del] = h.relay.requests.filter((q) => q.path.startsWith('/device/'));
  assert.equal(post?.method, 'POST');
  assert.equal(post?.body.toString('utf8'), '{"m":"é"}');
  assert.deepEqual(post?.rawNames.filter((n) => !['Host', 'Connection', 'Content-Length'].includes(n)), ['Authorization', 'Content-Type', 'X-GW-Auth']);
  assert.equal(post?.headers['x-gw-auth'], 'sig');
  assert.equal(del?.method, 'DELETE');
  assert.equal(del?.path, '/device/gw-gv-2622-0002/api/v1/log-notes/7?x=1');
  assert.equal(del?.body.length, 0);
  assert.deepEqual(del?.rawNames.filter((n) => !['Host', 'Connection'].includes(n)), ['Authorization']);
});

test('RW3 next(): a live message after the barrier on the session filters; null when none within the wait', async (t) => {
  t.after(() => h.stop());
  const topic = 'gw/v1/galvanicvoice/gw-gv-2622-0002/authz/refusal';
  h.relay.broker.onPublish = (p) => {
    if (p.topic.endsWith('/cmd')) h.relay.broker.publish(topic, '{"door":"cmd","reason":"counter","kid":"k","ctr":1,"hw":5,"shadow":false}');
  };
  const r = await session(['gw/v1/galvanicvoice/+/authz/refusal'], async (io) => {
    const none = await io.next((m) => m.topic === topic, 30);
    await io.publish('gw/v1/galvanicvoice/gw-gv-2622-0002/cmd', Buffer.from('{}'), { qos: 1, retain: false });
    const got = await io.next((m) => m.topic === topic, 2000);
    return { none, got: got?.payload.toString('utf8'), retained: got?.retained };
  });
  assert.equal(r.ok, true);
  if (!r.ok) return;
  assert.equal(r.rest?.none, null);
  assert.match(r.rest?.got ?? '', /"reason":"counter"/);
  assert.equal(r.rest?.retained, false);
});

test('RW9 a QoS 0 publish that ends the session reaches the broker (galvanicvoice#1856)', async (t) => {
  t.after(() => h.stop());
  // Large enough that the socket is still writing when the session returns.
  const big = Buffer.alloc(4 * 1024 * 1024, 0x61);
  const r = await session([], async (io) => {
    const a = await io.publish('gw/v1/galvanicvoice/gw-gv-2622-0002/bracelet/list/request', big, { qos: 0, retain: false });
    const b = await io.publish('gw/v1/commissioning/buzz', Buffer.from('{"mac":"x","ring_type":6}'), { qos: 0, retain: false });
    return [a, b];
  });
  assert.equal(r.ok, true);
  await new Promise((res) => setTimeout(res, 500));
  assert.deepEqual(
    h.relay.broker.published.map((p) => [p.topic, p.payload.length]),
    [
      ['gw/v1/galvanicvoice/gw-gv-2622-0002/bracelet/list/request', big.length],
      ['gw/v1/commissioning/buzz', 25],
    ],
  );
});
