// W3 fix round, C6 review findings 1, 3, 4 and 5 (w3-review-c6.md):
//   1. ota_command install with no url adds the bundle url of the channel the
//      Voice reports, as the app does (ota_handler.dart:367-372,
//      channel_head.dart:30-33);
//   3. fleet_config_set takes only the two lists the app's owner paths build:
//      one Voice's `enabled` flipped in the existing list
//      (mqtt_device_commands.dart:867-879) or the existing Voices reordered
//      (fleet_actions.dart:62-93);
//   4. the retry, refusal and fleet-version paths;
//   5. a number that is not a Dart int answers bad_args.
//
// Author: Piero Zucchelli

import assert from 'node:assert/strict';
import { beforeEach, test } from 'node:test';

import { fleetVersionAfter, signWithRetry } from '../src/tools/commands.js';
import type { SessionIo, LiveMessage } from '../src/transport/relay.js';
import type { SignContext, SignOutcome } from '../src/write/signer.js';
import { BOAT, type Harness, harness, masterStatus, signIn } from './helpers/harness.js';
import { call, connect } from './helpers/mcp.js';

const V = 'gw-gv-2622-0002';
const V3 = 'gw-gv-2622-0003';
const EPOCH = '0f1e2d3c-4b5a-4968-8776-655443322110';
let h: Harness;

beforeEach(async () => {
  h = await harness();
});

async function ready(enforcement = 'off'): Promise<string> {
  assert.deepEqual(await signIn(h), { signed_in: true });
  const w = await h.session.writer();
  if (!('key' in w)) throw new Error('no key');
  const text = JSON.stringify({
    boat_uuid: BOAT,
    enforcement,
    devices: [{ serial: V }],
    members: [{ role: 'owner', keys: [{ kid: w.key.kid }] }],
  });
  h.cloud.script('getBoatRecord', [{ result: { boat_uuid: BOAT, record_b64url: Buffer.from(text).toString('base64url'), counter: 1, issuer_seq: 1 } }]);
  masterStatus(h, V, { boot_epoch: EPOCH, features: { signed_write_verify: 1 } });
  return w.key.kid;
}

const otaPublished = (): string[] =>
  h.relay.broker.published.filter((p) => p.topic === `galvanicvoice/${V}/ota/command`).map((p) => p.payload.toString());

// ---- finding 1 ----

test('C6-1a ota install with no url: the url of the channel the Voice reports', async (t) => {
  t.after(() => h.stop());
  await ready();
  h.relay.broker.retain(`gw/v1/galvanicvoice/${V}/ota/status`, { channel: 'stable', current_version: '20261101-000000' });
  const m = await connect(h.session);
  t.after(() => m.close());
  const r = await call(m.client, 'ota_command', { voice: V, action: 'install' });
  assert.equal(r.isError, false, JSON.stringify(r.s));
  assert.deepEqual(otaPublished(), ['{"action":"install","url":"https://update.galvanicworks.com/galvanicvoice/stable.raucb"}']);
});

test('C6-1b the Voice id is matched lower-case, as the app keys it; the caller url wins', async (t) => {
  t.after(() => h.stop());
  await ready();
  h.relay.broker.retain(`gw/v1/galvanicvoice/${V}/ota/status`, { channel: 'beta' });
  const m = await connect(h.session);
  t.after(() => m.close());
  const a = await call(m.client, 'ota_command', { voice: 'GW-GV-2622-0002', action: 'install' });
  assert.equal(a.isError, false, JSON.stringify(a.s));
  const b = await call(m.client, 'ota_command', { voice: V, action: 'install', url: 'https://x/y.raucb' });
  assert.equal(b.isError, false, JSON.stringify(b.s));
  assert.deepEqual(
    h.relay.broker.published.filter((p) => p.topic.endsWith('/ota/command')).map((p) => p.payload.toString()),
    ['{"action":"install","url":"https://update.galvanicworks.com/galvanicvoice/beta.raucb"}', '{"action":"install","url":"https://x/y.raucb"}'],
  );
});

test('C6-1c no channel reported, or one that is not a plain name: no url, as the app (fixture case "no url")', async (t) => {
  t.after(() => h.stop());
  await ready();
  const m = await connect(h.session);
  t.after(() => m.close());
  const a = await call(m.client, 'ota_command', { voice: V, action: 'install' });
  assert.equal(a.isError, false, JSON.stringify(a.s));
  h.relay.broker.retain(`gw/v1/galvanicvoice/${V}/ota/status`, { channel: 'Beta' });
  const b = await call(m.client, 'ota_command', { voice: V, action: 'install' });
  assert.equal(b.isError, false, JSON.stringify(b.s));
  assert.deepEqual(otaPublished(), ['{"action":"install"}', '{"action":"install"}']);
});

// ---- finding 3 ----

const entry = (id: string, priority: number, enabled: boolean, user = false): Record<string, unknown> => ({
  device_id: id,
  priority,
  enabled,
  user_assigned: user,
});
const fleetPublished = (): string[] => h.relay.broker.published.filter((p) => p.topic === 'gw/v1/config/fleet').map((p) => p.payload.toString());

test('C6-3a fleet_config_set: one enabled flip of the retained list, or the retained Voices reordered, are sent', async (t) => {
  t.after(() => h.stop());
  await ready();
  h.relay.broker.retain('gw/v1/config/fleet', { version: 7, devices: [entry(V, 1, true, true), entry(V3, 2, true)] });
  const m = await connect(h.session);
  t.after(() => m.close());
  const flip = await call(m.client, 'fleet_config_set', { devices: [entry(V, 1, true, true), entry(V3, 2, false)], app_push: true });
  assert.equal(flip.isError, false, JSON.stringify(flip.s));
  const order = await call(m.client, 'fleet_config_set', {
    devices: [entry(V3, 1, true, true), entry(V, 2, true, true)],
    app_push: true,
  });
  assert.equal(order.isError, false, JSON.stringify(order.s));
  const out = fleetPublished().map((p) => JSON.parse(p) as { version: number; app_push: boolean; devices: unknown[] });
  assert.equal(out.length, 2);
  assert.equal(out[0]!.version, 8, 'the retained version + 1');
  assert.deepEqual(out[0]!.devices, [entry(V, 1, true, true), entry(V3, 2, false)]);
  assert.deepEqual(out[1]!.devices, [entry(V3, 1, true, true), entry(V, 2, true, true)]);
});

test('C6-3b fleet_config_set: any other list answers bad_args and nothing is published', async (t) => {
  t.after(() => h.stop());
  await ready();
  const m = await connect(h.session);
  t.after(() => m.close());
  const flip = { devices: [entry(V, 1, true, true), entry(V3, 2, false)], app_push: true };
  // No retained list: nothing to change.
  const none = await call(m.client, 'fleet_config_set', flip);
  assert.equal(none.s['reason'], 'bad_args', JSON.stringify(none.s));
  h.relay.broker.retain('gw/v1/config/fleet', { version: 7, devices: [entry(V, 1, true, true), entry(V3, 2, true)] });
  const bad: Record<string, unknown>[] = [
    { devices: [entry(V, 1, true, true)], app_push: true }, // a partial list
    { devices: [entry(V, 1, false, true), entry(V3, 2, false)], app_push: true }, // every Voice on standby
    { devices: [entry(V, 1, true, true), entry(V3, 5, false)], app_push: true }, // a flip and another change
    { devices: [entry(V, 1, true, true), entry(V3, 2, false)] }, // no app_push: not an owner push
    { devices: [entry(V3, 1, true, true), entry(V, 2, false, true)], app_push: true }, // a reorder that disables
    { devices: [entry(V3, 1, true, true), entry('gw-gv-2622-0009', 2, true, true)], app_push: true }, // a stranger
    { devices: [entry(V3, 2, true, true), entry(V, 1, true, true)], app_push: true }, // priorities not 1..n
    { devices: [entry(V, 1, true, true), { ...entry(V3, 2, false), extra: 1 }], app_push: true }, // a new member
  ];
  for (const a of bad) {
    const r = await call(m.client, 'fleet_config_set', a);
    assert.equal(r.isError, true, JSON.stringify(a));
    assert.equal(r.s['reason'], 'bad_args', JSON.stringify([a, r.s]));
  }
  assert.deepEqual(fleetPublished(), []);
});

// ---- finding 5 ----

test('C6-5 a number that is not a Dart int answers bad_args, nothing published', async (t) => {
  t.after(() => h.stop());
  await ready();
  const m = await connect(h.session);
  t.after(() => m.close());
  const r = await call(m.client, 'voice_config_set', { voice: V, changes: { x: 1e21 } });
  assert.equal(r.isError, true);
  assert.equal(r.s['reason'], 'bad_args', JSON.stringify(r.s));
  assert.equal(h.relay.broker.published.length, 0);
});

// ---- finding 4 ----

test('C6-4a a non-shadow MQTT refusal of the own write fails the call with refused', async (t) => {
  t.after(() => h.stop());
  const kid = await ready();
  h.relay.broker.onPublish = (p) => {
    if (!p.topic.endsWith('/param/set')) return;
    const j = JSON.parse(p.payload.toString()) as { gw_auth: { a_kid: string; a_ctr: number } };
    h.relay.broker.publish(
      `gw/v1/galvanicvoice/${V}/authz/refusal`,
      JSON.stringify({ door: 'param/set', reason: 'not_member', kid: j.gw_auth.a_kid, ctr: j.gw_auth.a_ctr, hw: null, shadow: false }),
    );
  };
  const m = await connect(h.session);
  t.after(() => m.close());
  const r = await call(m.client, 'voice_param_set', { voice: V, key: 'led.full_dark', value: true });
  assert.equal(r.isError, true);
  assert.equal(r.s['reason'], 'refused');
  const body = r.s['body'] as { sent: boolean; refusal: { reason: string; kid: string; shadow: boolean } };
  assert.equal(body.sent, true);
  assert.deepEqual([body.refusal.reason, body.refusal.kid, body.refusal.shadow], ['not_member', kid, false]);
});

test("C6-4b a Voice's REST 403 refusal reaches the tool's result (refused), not a relay word", async (t) => {
  t.after(() => h.stop());
  const kid = await ready();
  h.relay.deviceReplies.set(`/device/${V}/api/v1/maintenance/items`, {
    status: 403,
    body: JSON.stringify({ door: 'rest_maintenance', reason: 'not_member', kid, ctr: 1, hw: null, shadow: false }),
  });
  const m = await connect(h.session);
  t.after(() => m.close());
  const r = await call(m.client, 'maintenance_item_create', { body: { name: 'Impeller' } });
  assert.equal(r.isError, true);
  assert.equal(r.s['reason'], 'refused', JSON.stringify(r.s));
  assert.equal((r.s['body'] as { refusal: { reason: string } }).refusal.reason, 'not_member');
  assert.notEqual(h.session.transport.thirdPartyApps(BOAT), 'off');
});

test('C6-4c fleetVersionAfter: the retained version + 1, else 1', (t) => {
  t.after(() => h.stop());
  assert.equal(fleetVersionAfter(null), 1);
  assert.equal(fleetVersionAfter(Buffer.from('{"version":6991,"devices":[]}')), 6992);
  assert.equal(fleetVersionAfter(Buffer.from('{"version":0}')), 1);
  assert.equal(fleetVersionAfter(Buffer.from('{"version":-3}')), 1);
  assert.equal(fleetVersionAfter(Buffer.from('{"version":1.5}')), 1);
  assert.equal(fleetVersionAfter(Buffer.from('{"version":"7"}')), 1);
  assert.equal(fleetVersionAfter(Buffer.from('not json')), 1);
});

/** A SessionIo that records publishes and answers next() from a script. */
function fakeIo(replies: (LiveMessage | null)[]): { io: SessionIo; published: string[] } {
  const published: string[] = [];
  const io = {
    masterId: V,
    connectGeneration: 1,
    voices: () => new Map(),
    last: () => null,
    publish: async (topic: string, payload: Buffer) => {
      published.push(`${topic} ${payload.toString()}`);
      return { ok: true as const };
    },
    write: async () => assert.fail('no write'),
    next: async (match: (m: LiveMessage) => boolean) => {
      const m = replies.shift() ?? null;
      return m !== null && match(m) ? m : null;
    },
  } as unknown as SessionIo;
  return { io, published };
}
const live = (id: string): LiveMessage => ({ topic: `gw/v1/galvanicvoice/${id}/status`, payload: Buffer.from('{}'), retained: false, received_ms: 0 });
const ctxOf = (authority: string | null): SignContext => ({ authority }) as unknown as SignContext;

test('C6-4d signWithRetry: a missing U-proof asks that Voice for publish_status and signs once more after its live /status', async (t) => {
  t.after(() => h.stop());
  const { io, published } = fakeIo([live(V3)]);
  const outcomes: SignOutcome[] = [
    { kind: 'notNow', why: 'no U-proof', requestStatusOf: V3 },
    { kind: 'unsignedAllowed', why: 'second' },
  ];
  let signs = 0;
  const r = await signWithRetry(io, ctxOf(V), async () => outcomes[signs++]!);
  assert.equal(signs, 2);
  assert.deepEqual(r, { kind: 'unsignedAllowed', why: 'second' });
  assert.deepEqual(published, [`gw/v1/galvanicvoice/${V3}/cmd {"command":"publish_status"}`]);
});

test('C6-4e signWithRetry: "no target Voice yet" asks the authority; no live /status = the first outcome, signed once', async (t) => {
  t.after(() => h.stop());
  const a = fakeIo([live(V)]);
  let signs = 0;
  const first: SignOutcome = { kind: 'notNow', why: 'no target Voice yet' };
  const r = await signWithRetry(a.io, ctxOf(V), async () => (signs++ === 0 ? first : { kind: 'unsignedAllowed', why: 'x' }));
  assert.equal(signs, 2);
  assert.equal(r.kind, 'unsignedAllowed');
  assert.deepEqual(a.published, [`gw/v1/galvanicvoice/${V}/cmd {"command":"publish_status"}`]);

  const b = fakeIo([null]);
  signs = 0;
  const r2 = await signWithRetry(b.io, ctxOf(V), async () => {
    signs++;
    return first;
  });
  assert.equal(signs, 1);
  assert.deepEqual(r2, first);

  const c = fakeIo([]);
  signs = 0;
  const r3 = await signWithRetry(c.io, ctxOf(null), async () => {
    signs++;
    return { kind: 'notNow', why: 'session boat not known yet' };
  });
  assert.equal(signs, 1, 'a cause a /status cannot lift is not retried');
  assert.equal(r3.kind, 'notNow');
  assert.deepEqual(c.published, []);
});

test('C6-6 set_chain: a length of 0 or less answers bad_args with the reason, nothing published (galvanicvoice#1854)', async (t) => {
  t.after(() => h.stop());
  await ready();
  const m = await connect(h.session);
  t.after(() => m.close());
  for (const length_m of [0, -5]) {
    const r = await call(m.client, 'anchor_command', { voice: V, action: 'set_chain', length_m });
    assert.equal(r.isError, true, String(length_m));
    assert.equal(r.s['reason'], 'bad_args', JSON.stringify(r.s));
    assert.match(JSON.stringify(r.s), /above 0/);
  }
  assert.equal(h.relay.broker.published.length, 0);
  const ok = await call(m.client, 'anchor_command', { voice: V, action: 'set_chain', length_m: 30 });
  assert.equal(ok.isError, false, JSON.stringify(ok.s));
  assert.equal(h.relay.broker.published.filter((p) => p.topic.endsWith('/anchor/command')).length, 1);
});
