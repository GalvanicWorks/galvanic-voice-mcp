// The relay transport ashore (W2 design §1.12 as amended: one relay session
// per read, closed at the end of the call). Doc 0132 §10.1 connector rows.
//
// Author: Piero Zucchelli

import assert from 'node:assert/strict';
import { beforeEach, test } from 'node:test';

import { FILTERS } from '../src/tools/read.js';
import { HEADER_WAIT_MS, RelayTransport, STATUS_FILTER } from '../src/transport/relay.js';
import { refusal } from './helpers/fake_relay.js';
import { BOAT, type Harness, harness, masterStatus, noAbort, signIn } from './helpers/harness.js';

let h: Harness;

beforeEach(async () => {
  h = await harness();
  assert.deepEqual(await signIn(h), { signed_in: true });
  masterStatus(h);
});

const readLive = async () => {
  const g = await h.session.gate();
  assert.equal(g.ok, true);
  if (!g.ok) throw new Error('gate');
  return h.session.transport.read(g.boat, g.jwt, { filters: FILTERS.boat_live, signal: noAbort() });
};

const restRead = async (path: string) => {
  const g = await h.session.gate();
  if (!g.ok) throw new Error('gate');
  return h.session.transport.read(g.boat, g.jwt, { filters: [], signal: noAbort(), rest: (get) => get(path) });
};

test('smoke: one read dials once, reads the retained status, closes', async (t) => {
  t.after(() => h.stop());
  h.relay.broker.retain('gw/v1/gw-gv-2622-0002/nav/state', { sog: 5 });
  const r = await readLive();
  assert.equal(r.ok, true);
  if (!r.ok) return;
  assert.equal(r.masterId, 'gw-gv-2622-0002');
  assert.deepEqual(
    r.cache.values(FILTERS.boat_live, undefined, h.clock.ms).map((v) => [v.topic, v.payload, v.retained]),
    [['gw/v1/gw-gv-2622-0002/nav/state', { sog: 5 }, true]],
  );
  assert.equal(h.relay.boatRequests().length, 1);
  await new Promise((r) => setTimeout(r, 50));
  assert.equal(h.relay.broker.connected, 0, 'the session is closed at the end of the call');
});

test('(F) RT1 403 third_party_apps_off on /boat/: the word from the same request, third_party_apps off, nothing further opened', async (t) => {
  t.after(() => h.stop());
  h.relay.boatReplies = [refusal('third_party_apps_off')];
  const r = await readLive();
  assert.deepEqual(r, { ok: false, kind: 'refused', word: 'third_party_apps_off', via: 'http403' });
  assert.equal(h.relay.requests.length, 1, 'one request, no probe GET');
  assert.equal(h.session.transport.thirdPartyApps(BOAT), 'off');
  const before = h.relay.requests.length;
  assert.equal((await readLive()).ok, false);
  assert.equal((await restRead('/api/v1/track')).ok, false);
  assert.equal(h.relay.requests.length, before, 'no further request of any kind for the boat');
});

test('(F) RT2 403 node_needs_update: needs_update, nothing further opened', async (t) => {
  t.after(() => h.stop());
  h.relay.boatReplies = [refusal('node_needs_update')];
  assert.deepEqual(await readLive(), { ok: false, kind: 'refused', word: 'node_needs_update', via: 'http403' });
  assert.equal(h.session.transport.thirdPartyApps(BOAT), 'needs_update');
  await readLive();
  assert.equal(h.relay.requests.length, 1);
});

test('(F) RT3 a session closed with 1008 third_party_apps_off: the same word, off, no redial', async (t) => {
  t.after(() => h.stop());
  h.relay.onAccept = (ws) => ws.close(1008, 'third_party_apps_off');
  const r = await readLive();
  assert.deepEqual(r, { ok: false, kind: 'refused', word: 'third_party_apps_off', via: 'close1008' });
  assert.equal(h.session.transport.thirdPartyApps(BOAT), 'off');
  assert.equal((await readLive()).ok, false);
  assert.equal(h.relay.boatRequests().length, 1, 'no redial');
});

test('RT4 403 on /device/: refusal of the boat; the /boat/ session is closed; no further request', async (t) => {
  t.after(() => h.stop());
  h.relay.deviceDefault = { status: 403, body: 'not_captain\n' };
  const r = await restRead('/api/v1/track');
  assert.deepEqual(r, { ok: false, kind: 'refused', word: 'not_captain', via: 'http403' });
  await new Promise((res) => setTimeout(res, 50));
  assert.equal(h.relay.broker.connected, 0);
  const n = h.relay.requests.length;
  assert.equal((await readLive()).ok, false);
  assert.equal(h.relay.requests.length, n);
});

test('RT5 gv_select_boat after a refusal: GwJwt re-issued, one new dial at the next read', async (t) => {
  t.after(() => h.stop());
  h.relay.boatReplies = [refusal('third_party_apps_off'), 'accept'];
  await readLive();
  const issued = h.cloud.calls('issueGwJwt').length;
  assert.deepEqual(await h.session.selectBoat(BOAT), { ok: true });
  assert.equal(h.cloud.calls('issueGwJwt').length, issued + 1);
  assert.equal((await readLive()).ok, true);
  assert.equal(h.relay.boatRequests().length, 2);
});

test('RT6 429 with Retry-After: no dial before it, one after; retry_after_s reported', async (t) => {
  t.after(() => h.stop());
  h.relay.boatReplies = [{ status: 429, body: 'too many\n', headers: { 'Retry-After': '7' } }, 'accept'];
  const r = await readLive();
  assert.deepEqual(r, { ok: false, kind: 'http', status: 429, body: 'too many\n', retryAfterS: 7 });
  h.clock.ms += 3000;
  const r2 = await readLive();
  assert.equal(r2.ok, false);
  if (!r2.ok && r2.kind === 'http') assert.equal(r2.retryAfterS, 4);
  assert.equal(h.relay.boatRequests().length, 1);
  h.clock.ms += 4000;
  assert.equal((await readLive()).ok, true);
  assert.equal(h.relay.boatRequests().length, 2);
});

test('RT7 401: GwJwt dropped, the next call issues a new one; no retry inside the failing call', async (t) => {
  t.after(() => h.stop());
  h.relay.boatReplies = [{ status: 401, body: 'unauthorized\n' }, 'accept'];
  const issued = h.cloud.calls('issueGwJwt').length;
  const r = await readLive();
  assert.equal(r.ok, false);
  assert.equal(h.relay.boatRequests().length, 1);
  assert.equal(h.cloud.calls('issueGwJwt').length, issued);
  assert.equal((await readLive()).ok, true);
  assert.equal(h.cloud.calls('issueGwJwt').length, issued + 1);
  const auths = h.relay.boatRequests().map((q) => q.headers.authorization);
  assert.notEqual(auths[0], auths[1]);
});

test('RT8 503 master not connected: reported as received, not sticky', async (t) => {
  t.after(() => h.stop());
  h.relay.deviceDefault = { status: 503, body: 'master not connected\n' };
  const r = await restRead('/api/v1/track');
  assert.equal(r.ok, true);
  if (r.ok) assert.deepEqual(r.rest, { ok: false, kind: 'http', status: 503, body: 'master not connected\n' });
  h.relay.deviceDefault = { status: 200, body: '[]' };
  const r2 = await restRead('/api/v1/track');
  assert.equal(r2.ok, true);
  if (r2.ok) assert.deepEqual(r2.rest, { ok: true, status: 200, body: [] });
});

test('(F) RT9 declares nothing: upgrade and /device/ headers; client id 22 lowercase hex, new per dial', async (t) => {
  t.after(() => h.stop());
  await restRead('/api/v1/track');
  await readLive();
  const allowedWs = new Set([
    'host',
    'connection',
    'upgrade',
    'sec-websocket-key',
    'sec-websocket-version',
    'sec-websocket-protocol',
    'sec-websocket-extensions',
    'authorization',
  ]);
  for (const q of h.relay.boatRequests()) {
    for (const n of q.rawNames) assert.ok(allowedWs.has(n.toLowerCase()), `upgrade header ${n}`);
    assert.equal(q.headers['sec-websocket-protocol'], 'mqtt');
  }
  const dev = h.relay.deviceRequests();
  assert.equal(dev.length, 1);
  assert.deepEqual(dev[0]!.rawNames.map((n) => n.toLowerCase()).sort(), ['authorization', 'connection', 'host']);
  const ids = h.relay.broker.clientIds;
  assert.equal(ids.length, 2);
  for (const id of ids) assert.match(id, /^[0-9a-f]{22}$/);
  assert.notEqual(ids[0], ids[1]);
});

test('RT10 the status filter is subscribed at connect; master id from is_master; voices from /status fields', async (t) => {
  t.after(() => h.stop());
  h.relay.broker.retain('gw/v1/galvanicvoice/gw-gv-2622-0003/status', {
    device_id: 'gw-gv-2622-0003',
    location: 'COCKPIT',
    is_master: false,
  });
  const r = await readLive();
  assert.equal(r.ok, true);
  assert.equal(h.relay.broker.subscribes[0]![0], STATUS_FILTER);
  assert.equal(h.session.transport.masterId(BOAT), 'gw-gv-2622-0002');
  const v = [...h.session.transport.state(BOAT).voices.values()].sort((a, b) => a.id.localeCompare(b.id));
  assert.deepEqual(
    v.map((x) => [x.id, x.location, x.is_master, x.features]),
    [
      ['gw-gv-2622-0002', 'SALON', true, { x: 1 }],
      ['gw-gv-2622-0003', 'COCKPIT', false, null],
    ],
  );
});

test('RT11 third_party_apps from the master /status node_access: 1 on, 0 off, absent unknown', async (t) => {
  t.after(() => h.stop());
  for (const [na, want] of [[1, 'on'], [0, 'off'], [undefined, 'unknown']] as const) {
    masterStatus(h, 'gw-gv-2622-0002', na === undefined ? {} : { node_access: na });
    await readLive();
    assert.equal(h.session.transport.thirdPartyApps(BOAT), want, String(na));
  }
});

test('RT12 (amended: no standing stream) every read opens its own session and closes it; nothing open between calls', async (t) => {
  t.after(() => h.stop());
  await readLive();
  await new Promise((r) => setTimeout(r, 30));
  assert.equal(h.relay.broker.connected, 0);
  await readLive();
  await new Promise((r) => setTimeout(r, 30));
  assert.equal(h.relay.broker.connected, 0);
  assert.equal(h.relay.boatRequests().length, 2);
  assert.ok(!h.lines.some((l) => l.includes('relay_idle_close_seconds')));
});

test('RT14 the header wait is the app kHeaderTimeout, 20 s', async (t) => {
  t.after(() => h.stop());
  assert.equal(HEADER_WAIT_MS, 20_000);
});

test('RT-1861 a wss relay that accepts and never answers fails at the handshake wait, not twice it (galvanicvoice#1861)', async (t) => {
  const { createServer } = await import('node:net');
  const held: import('node:net').Socket[] = [];
  const srv = createServer((sock) => held.push(sock)); // accepts, never answers
  await new Promise<void>((r) => srv.listen(0, '127.0.0.1', r));
  t.after(() => {
    for (const s of held) s.destroy();
    srv.close();
    return h.stop();
  });
  const port = (srv.address() as import('node:net').AddressInfo).port;
  const relay = new RelayTransport({
    relayBase: `https://127.0.0.1:${port}`,
    relayWsBase: `wss://127.0.0.1:${port}`,
    log: () => undefined,
    cacheMaxTopics: null,
    handshakeWaitMs: 1000,
    onUnauthorized: async () => undefined,
  });
  const t0 = Date.now();
  const r = await relay.read('aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee', 'jwt', { filters: [], signal: new AbortController().signal });
  const ms = Date.now() - t0;
  assert.equal(r.ok, false);
  if (r.ok) return;
  assert.equal(r.kind, 'network');
  assert.match((r as { message: string }).message, /no answer from the relay within 1 s/);
  assert.ok(ms >= 950 && ms < 1500, `failed after ${ms} ms`);
});
