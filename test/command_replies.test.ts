// W4 P1: the command tools wait, as the app, for the Voice's answer to the
// write and return it (or no_reply), through the fake relay with a scripted
// Voice (broker.onPublish). commandWaitMs records the app bound asked for and
// shortens every wait to WAIT ms.
//
// Author: Piero Zucchelli

import assert from 'node:assert/strict';
import { beforeEach, test } from 'node:test';

import { p256 } from '@noble/curves/nist.js';

import { CATALOGUE, type MqttRow, type Reply } from '../src/commands/catalogue.js';
import { mqttUnsigned } from '../src/signing/format.js';
import type { PersonKey } from '../src/signing/person_key.js';
import { REFUSAL_FILTER } from '../src/tools/commands.js';
import { BOAT, type Harness, harness, masterStatus, signIn } from './helpers/harness.js';
import { call, connect } from './helpers/mcp.js';

const V = 'gw-gv-2622-0002';
const OTHER = 'gw-gv-2622-0003';
const EPOCH = '0f1e2d3c-4b5a-4968-8776-655443322110';
const WAIT = 200;
let h: Harness;
let waits: number[];

beforeEach(async () => {
  waits = [];
  h = await harness({
    deps: {
      commandWaitMs: (ms: number) => {
        waits.push(ms);
        return WAIT;
      },
    },
  });
});

async function ready(): Promise<PersonKey> {
  assert.deepEqual(await signIn(h), { signed_in: true });
  const w = await h.session.writer();
  if (!('key' in w)) throw new Error('no key');
  const text = JSON.stringify({ boat_uuid: BOAT, enforcement: 'off', devices: [{ serial: V }], members: [{ role: 'owner', keys: [{ kid: w.key.kid }] }] });
  h.cloud.script('getBoatRecord', [{ result: { boat_uuid: BOAT, record_b64url: Buffer.from(text).toString('base64url'), counter: 1, issuer_seq: 1 } }]);
  masterStatus(h, V, { boot_epoch: EPOCH, features: { signed_write_verify: 1 } });
  return w.key;
}

type Pub = { topic: string; payload: Buffer };
const body = (p: Pub): Record<string, unknown> => JSON.parse(p.payload.toString()) as Record<string, unknown>;
const send = (topic: string, payload: unknown): void => h.relay.broker.publish(topic, payload);
/** The scripted Voice answers the n-th publish on a topic ending with suffix (1-based). */
function voice(suffix: string, answer: (p: Pub, n: number) => void): void {
  let n = 0;
  h.relay.broker.onPublish = (p) => {
    if (p.topic.endsWith(suffix)) answer(p, ++n);
  };
}
const replies = (s: Record<string, unknown>): { topic: string; payload: Record<string, unknown> }[] =>
  s['reply'] as { topic: string; payload: Record<string, unknown> }[];
const failBody = (s: Record<string, unknown>): Record<string, unknown> => s['body'] as Record<string, unknown>;

async function client(): Promise<Awaited<ReturnType<typeof connect>>> {
  const m = await connect(h.session);
  return m;
}

test('RP1 config/resp returned as received', async (t) => {
  t.after(() => h.stop());
  await ready();
  const m = await client();
  t.after(() => m.close());
  const resp = `gw/v1/galvanicvoice/${V}/config/resp`;
  voice('/config/set', () => send(resp, { status: 'ok', message: 'Configuration updated' }));
  const r = await call(m.client, 'voice_config_set', { voice: V, changes: { a: 1 } });
  assert.equal(r.isError, false, JSON.stringify(r.s));
  assert.equal(r.s['refusal'], null);
  assert.equal(replies(r.s).length, 1);
  assert.equal(replies(r.s)[0]!.topic, resp);
  assert.deepEqual(replies(r.s)[0]!.payload, { status: 'ok', message: 'Configuration updated' });
  assert.deepEqual(waits, [5000]);
});

test("RP2 another Voice's config/resp is ignored: no_reply", async (t) => {
  t.after(() => h.stop());
  await ready();
  const m = await client();
  t.after(() => m.close());
  voice('/config/set', () => send(`gw/v1/galvanicvoice/${OTHER}/config/resp`, { status: 'ok' }));
  const r = await call(m.client, 'voice_config_set', { voice: V, changes: { a: 1 } });
  assert.equal(r.isError, true);
  assert.equal(r.s['reason'], 'no_reply');
  assert.equal(failBody(r.s)['sent'], true);
  assert.deepEqual(failBody(r.s)['reply'], []);
});

test('RP3 voice_messages_set takes only the resp carrying its rid', async (t) => {
  t.after(() => h.stop());
  await ready();
  const m = await client();
  t.after(() => m.close());
  const resp = `gw/v1/galvanicvoice/${V}/voice_messages/resp`;
  voice('/voice_messages/set', (p) => {
    send(resp, { rid: 'someone-else', ok: true });
    send(resp, { rid: body(p)['rid'], ok: true });
  });
  const r = await call(m.client, 'voice_messages_set', { voice: V, set: [{ scope: 'all', name: 'x', state: 'on' }] });
  assert.equal(r.isError, false, JSON.stringify(r.s));
  assert.equal(replies(r.s).length, 1);
  assert.equal(replies(r.s)[0]!.payload['rid'], body(h.relay.broker.published.at(-1)!)['rid']);
});

test('RP4 captain_settings_set matches req_id from any Voice', async (t) => {
  t.after(() => h.stop());
  await ready();
  const m = await client();
  t.after(() => m.close());
  voice('/settings/captain/set', (p) => send(`gw/v1/galvanicvoice/${OTHER}/settings/captain/set/response`, { req_id: body(p)['req_id'], ok: true }));
  const a = await call(m.client, 'captain_settings_set', { voice: V, op: 'set', by_uid: 'u1', captain_uid: 'u1' });
  assert.equal(a.isError, false, JSON.stringify(a.s));
  assert.equal(replies(a.s).length, 1);
  voice('/settings/captain/set', () => send(`gw/v1/galvanicvoice/${V}/settings/captain/set/response`, { req_id: 'u1_1', ok: true }));
  const b = await call(m.client, 'captain_settings_set', { voice: V, op: 'set', by_uid: 'u1', captain_uid: 'u1' });
  assert.equal(b.s['reason'], 'no_reply');
});

test('RP5 alert_acknowledge: the resp topic Voice is compared lower-cased', async (t) => {
  t.after(() => h.stop());
  await ready();
  const m = await client();
  t.after(() => m.close());
  voice('/alerts/app_ack', () => send('gw/v1/GW-GV-2622-0002/alerts/app_ack/resp', { ok: true }));
  const r = await call(m.client, 'alert_acknowledge', { voice: V, code: 'X', by: 'Piero', role: 'owner' });
  assert.equal(r.isError, false, JSON.stringify(r.s));
  assert.equal(replies(r.s).length, 1);
  assert.deepEqual(waits, [5000]);
});

test('RP6 a shadow refusal does not end a reply wait; reported with the reply', async (t) => {
  t.after(() => h.stop());
  await ready();
  const m = await client();
  t.after(() => m.close());
  voice('/config/set', (p) => {
    const g = body(p)['gw_auth'] as { a_kid: string; a_ctr: number };
    send(`gw/v1/galvanicvoice/${V}/authz/refusal`, { door: 'config/set', reason: 'not_member', kid: g.a_kid, ctr: g.a_ctr, hw: null, shadow: true });
    send(`gw/v1/galvanicvoice/${V}/config/resp`, { status: 'ok' });
  });
  const r = await call(m.client, 'voice_config_set', { voice: V, changes: { a: 1 } });
  assert.equal(r.isError, false, JSON.stringify(r.s));
  assert.equal(r.s['signed'], true);
  assert.equal((r.s['refusal'] as { shadow_refusal: boolean }).shadow_refusal, true);
  assert.equal(replies(r.s).length, 1);
});

test('RP7 an own non-shadow refusal ends a reply wait: refused', async (t) => {
  t.after(() => h.stop());
  await ready();
  const m = await client();
  t.after(() => m.close());
  voice('/config/set', (p) => {
    const g = body(p)['gw_auth'] as { a_kid: string; a_ctr: number };
    send(`gw/v1/galvanicvoice/${V}/authz/refusal`, { door: 'config/set', reason: 'not_member', kid: g.a_kid, ctr: g.a_ctr, hw: null, shadow: false });
  });
  const r = await call(m.client, 'voice_config_set', { voice: V, changes: { a: 1 } });
  assert.equal(r.isError, true);
  assert.equal(r.s['reason'], 'refused');
});

test('RP8 logs_tail collects its chunks, in arrival order', async (t) => {
  t.after(() => h.stop());
  await ready();
  const m = await client();
  t.after(() => m.close());
  const resp = `gw/v1/galvanicvoice/${V}/logs/tail/response`;
  voice('/logs/tail/request', (p) => {
    const id = body(p)['request_id'];
    send(resp, { request_id: id, seq: 2, total: 3, lines: 'c' });
    send(resp, { request_id: 'logs_other', seq: 0, total: 3, lines: 'z' });
    send(resp, { request_id: id, seq: 0, total: 3, lines: 'a' });
    send(resp, { request_id: id, seq: 1, total: 3, lines: 'b' });
  });
  const r = await call(m.client, 'logs_tail', { voice: V, window_s: 60 });
  assert.equal(r.isError, false, JSON.stringify(r.s));
  assert.deepEqual(
    replies(r.s).map((x) => x.payload['seq']),
    [2, 0, 1],
  );
  assert.deepEqual(waits, [8000]);
});

test('RP9 logs_tail: two of three parts is no_reply with the parts; an error part ends it', async (t) => {
  t.after(() => h.stop());
  await ready();
  const m = await client();
  t.after(() => m.close());
  const resp = `gw/v1/galvanicvoice/${V}/logs/tail/response`;
  voice('/logs/tail/request', (p) => {
    const id = body(p)['request_id'];
    send(resp, { request_id: id, seq: 0, total: 3 });
    send(resp, { request_id: id, seq: 1, total: 3 });
  });
  const a = await call(m.client, 'logs_tail', { voice: V, window_s: 60 });
  assert.equal(a.s['reason'], 'no_reply');
  assert.equal((failBody(a.s)['reply'] as unknown[]).length, 2);
  voice('/logs/tail/request', (p) => send(resp, { request_id: body(p)['request_id'], status: 'error', error: 'x' }));
  const b = await call(m.client, 'logs_tail', { voice: V, window_s: 60 });
  assert.equal(b.isError, false, JSON.stringify(b.s));
  assert.equal(replies(b.s).length, 1);
});

test("RP10 wifi_scan: any Voice's network list ends it", async (t) => {
  t.after(() => h.stop());
  await ready();
  const m = await client();
  t.after(() => m.close());
  voice('/cmd', () => send(`gw/v1/${OTHER}/wifi/networks`, { networks: [] }));
  const r = await call(m.client, 'voice_command', { voice: V, verb: 'wifi_scan' });
  assert.equal(r.isError, false, JSON.stringify(r.s));
  assert.equal(replies(r.s)[0]!.topic, `gw/v1/${OTHER}/wifi/networks`);
  assert.deepEqual(waits, [10000]);
});

test("RP11 wifi_list_saved: another Voice's cmd/response is ignored", async (t) => {
  t.after(() => h.stop());
  await ready();
  const m = await client();
  t.after(() => m.close());
  voice('/cmd', () => {
    send(`gw/v1/${OTHER}/cmd/response`, { command: 'wifi_list_saved', status: 'success' });
    send(`gw/v1/${V}/cmd/response`, { command: 'wifi_list_saved', status: 'success', networks: [] });
  });
  const r = await call(m.client, 'voice_command', { voice: V, verb: 'wifi_list_saved' });
  assert.equal(r.isError, false, JSON.stringify(r.s));
  assert.equal(replies(r.s).length, 1);
  assert.equal(replies(r.s)[0]!.topic, `gw/v1/${V}/cmd/response`);
});

test("RP12 wifi_change and wifi_change_boat ask 95 s; wifi_ap_mode takes any Voice's answer", async (t) => {
  t.after(() => h.stop());
  await ready();
  const m = await client();
  t.after(() => m.close());
  for (const verb of ['wifi_change', 'wifi_change_boat']) {
    waits.length = 0;
    voice('/cmd', () => send(`gw/v1/${V}/cmd/response`, { command: verb, status: 'success' }));
    const r = await call(m.client, 'voice_command', { voice: V, verb, args: { ssid: 's', psk: 'p' } });
    assert.equal(r.isError, false, JSON.stringify(r.s));
    assert.deepEqual(waits, [95000], verb);
  }
  voice('/cmd', () => send(`gw/v1/${OTHER}/cmd/response`, { command: 'wifi_ap_mode', status: 'success' }));
  const ap = await call(m.client, 'voice_command', { voice: V, verb: 'wifi_ap_mode' });
  assert.equal(ap.isError, false, JSON.stringify(ap.s));
  assert.equal(replies(ap.s).length, 1);
});

function verifies(key: PersonKey, p: Pub): boolean {
  const text = p.payload.toString();
  const j = JSON.parse(text) as { gw_auth: Record<string, string | number>; sig: string };
  const u = mqttUnsigned({
    topic: p.topic,
    body: `${text.slice(0, text.indexOf(',"gw_auth"'))}}`,
    auth: { target: V, boat: BOAT, kid: key.kid, counter: j.gw_auth['a_ctr'] as number, epoch: EPOCH },
  })!;
  const spki = Buffer.from(key.pubB64url, 'base64url');
  return p256.verify(Buffer.from(j.sig, 'base64url'), u.message, spki.subarray(spki.length - 65), { prehash: true, lowS: false, format: 'compact' });
}

test('RP13 voice_param_set held: answered on the 3rd send, same rid, re-signed', async (t) => {
  t.after(() => h.stop());
  const key = await ready();
  const m = await client();
  t.after(() => m.close());
  voice('/param/set', (p, n) => {
    if (n === 3) send(`gw/v1/galvanicvoice/${V}/param/resp`, { rid: body(p)['rid'], results: { 'led.full_dark': { r: 'applied', v: true } } });
  });
  const r = await call(m.client, 'voice_param_set', { voice: V, key: 'led.full_dark', value: true });
  assert.equal(r.isError, false, JSON.stringify(r.s));
  assert.equal(r.s['attempts'], 3);
  const sent = h.relay.broker.published.filter((p) => p.topic.endsWith('/param/set'));
  assert.equal(sent.length, 3);
  assert.equal(new Set(sent.map((p) => body(p)['rid'])).size, 1);
  assert.equal(new Set(sent.map((p) => (body(p)['gw_auth'] as { a_ctr: number }).a_ctr)).size, 3);
  for (const p of sent) assert.ok(verifies(key, p));
  assert.deepEqual(waits, [4000, 8000, 16000]);
});

test('RP14 voice_param_set held: never answered, six sends, no_reply', async (t) => {
  t.after(() => h.stop());
  await ready();
  const m = await client();
  t.after(() => m.close());
  const r = await call(m.client, 'voice_param_set', { voice: V, key: 'led.full_dark', value: true });
  assert.equal(r.s['reason'], 'no_reply');
  assert.equal(failBody(r.s)['attempts'], 6);
  assert.equal(h.relay.broker.published.filter((p) => p.topic.endsWith('/param/set')).length, 6);
  assert.deepEqual(waits, [4000, 8000, 16000, 32000, 32000, 32000]);
});

test('RP15 set_volume held: an error reply does not confirm, the second send does', async (t) => {
  t.after(() => h.stop());
  await ready();
  const m = await client();
  t.after(() => m.close());
  voice('/cmd', (_p, n) => send(`gw/v1/${V}/cmd/response`, { command: 'set_volume', status: n === 1 ? 'error' : 'success' }));
  const r = await call(m.client, 'voice_command', { voice: V, verb: 'set_volume', args: { percent: 40 } });
  assert.equal(r.isError, false, JSON.stringify(r.s));
  assert.equal(r.s['attempts'], 2);
  assert.deepEqual(
    replies(r.s).map((x) => x.payload['status']),
    ['error', 'success'],
  );
  assert.equal(h.relay.broker.published.filter((p) => p.topic.endsWith('/cmd')).length, 2);
});

test('RP16 an unsigned reply row waits for its reply', async (t) => {
  t.after(() => h.stop());
  await ready();
  const m = await client();
  t.after(() => m.close());
  voice('/cmd', () => send(`gw/v1/${V}/cmd/response`, { command: 'wifi_list_saved', status: 'success' }));
  const r = await call(m.client, 'voice_command', { voice: V, verb: 'wifi_list_saved' });
  assert.equal(r.isError, false, JSON.stringify(r.s));
  assert.equal(r.s['signed'], false);
  assert.equal(r.s['unsigned_why'], 'not a signed door');
  assert.equal(replies(r.s).length, 1);
});

test('RP17 a row with no reply is unchanged', async (t) => {
  t.after(() => h.stop());
  await ready();
  const m = await client();
  t.after(() => m.close());
  // A signed verb with no reply (voice_command reboot, door cmd:reboot, owner): the refusal wait only.
  const a = await call(m.client, 'voice_command', { voice: V, verb: 'reboot' });
  assert.equal(a.isError, false, JSON.stringify(a.s));
  assert.deepEqual(a.s, { topic: `gw/v1/galvanicvoice/${V}/cmd`, sent: true, signed: true, refusal: null });
  assert.deepEqual(waits, [5000]);
  waits.length = 0;
  for (const [tool, args] of [
    ['nmea_inventory_get', { voice: V }],
    ['telemetry_history_request', { voice: V, kind: 'wind' }],
  ] as const) {
    const b = await call(m.client, tool, args);
    assert.equal(b.isError, false, JSON.stringify(b.s));
    assert.equal(b.s['signed'], false, tool);
    assert.equal('reply' in b.s, false, tool);
  }
  assert.deepEqual(waits, []);
});

test('RP18 commissioning replies matched as the app matches them', async (t) => {
  t.after(() => h.stop());
  await ready();
  const m = await client();
  t.after(() => m.close());
  const cases: [string, Record<string, unknown>, string, (p: Pub) => [string, unknown], number][] = [
    ['bracelet_command', { mac: 'AA:BB:CC:DD:EE:FF', command: 'BUZZ' }, '/command', () => ['gw/v1/bracelet/AA:BB:CC:DD:EE:FF/result', { ok: true }], 40000],
    [
      'bracelet_register',
      { voice: V, mac: 'aa:bb:cc:dd:ee:ff', serial: 's1' },
      '/bracelet/register',
      () => [`gw/v1/galvanicvoice/${V}/bracelet/register/response`, { mac: 'AA:BB:CC:DD:EE:FF', ok: true }],
      30000,
    ],
    [
      'bracelet_unregister',
      { voice: V, mac: 'aa-bb-cc-dd-ee-ff' },
      '/bracelet/unregister',
      () => [`gw/v1/galvanicvoice/${V}/bracelet/unregister/response`, { mac: 'AA:BB:CC:DD:EE:FF', ok: true }],
      10000,
    ],
    ['bracelet_list', { voice: V }, '/bracelet/list/request', () => [`gw/v1/galvanicvoice/${V}/bracelet/list/response`, { bracelets: [{ mac: 'AA:BB:CC:DD:EE:FF' }] }], 10000],
    ['voice_register', { voice: V, target: OTHER }, '/voice/register', () => [`gw/v1/galvanicvoice/${V}/voice/register/response`, { device_id: OTHER.toUpperCase() }], 8000],
    ['voice_unregister', { voice: V, target: OTHER }, '/voice/unregister', () => [`gw/v1/galvanicvoice/${V}/voice/unregister/response`, { device_id: OTHER }], 10000],
  ];
  for (const [tool, args, suffix, answer, ms] of cases) {
    waits.length = 0;
    voice(suffix, (p) => send(...answer(p)));
    const r = await call(m.client, tool, args);
    assert.equal(r.isError, false, `${tool} ${JSON.stringify(r.s)}`);
    assert.equal(replies(r.s).length, 1, tool);
    assert.deepEqual(waits, [ms], tool);
  }
});

test('RP19 the reply filter is in the SUBSCRIBE of the session that publishes', async (t) => {
  t.after(() => h.stop());
  await ready();
  const m = await client();
  t.after(() => m.close());
  voice('/config/set', () => send(`gw/v1/galvanicvoice/${V}/config/resp`, { status: 'ok' }));
  const r = await call(m.client, 'voice_config_set', { voice: V, changes: { a: 1 } });
  assert.equal(r.isError, false, JSON.stringify(r.s));
  const sub = h.relay.broker.subscribes.filter((s) => s.includes(REFUSAL_FILTER)).at(-1)!;
  assert.ok(sub.includes('gw/v1/galvanicvoice/+/config/resp'), JSON.stringify(sub));
});

// RT1 / RT2: the reply table of the W4 P1 design §2.3, row by row.
const A = { voice: V, mac: 'aa:bb:cc:dd:ee:ff', target: OTHER };
const CMD = 'gw/v1/+/cmd/response';
const TABLE: [string, Record<string, unknown>, string[], Reply['wait']][] = [
  ['voice_config_set', A, ['gw/v1/galvanicvoice/+/config/resp'], { ms: 5000 }],
  ['alert_acknowledge', A, ['gw/v1/+/alerts/app_ack/resp'], { ms: 5000 }],
  ['voice_messages_set', A, ['gw/v1/galvanicvoice/+/voice_messages/resp'], { ms: 5000 }],
  ['captain_settings_set', A, ['gw/v1/galvanicvoice/+/settings/captain/set/response'], { ms: 5000 }],
  ['voice_param_set', A, ['gw/v1/galvanicvoice/+/param/resp'], 'held'],
  ['logs_tail', A, ['gw/v1/galvanicvoice/+/logs/tail/response'], { ms: 8000 }],
  ['voice_command', { ...A, verb: 'set_volume', args: { percent: 1 } }, [CMD], 'held'],
  ['voice_command', { ...A, verb: 'wifi_scan' }, ['gw/v1/+/wifi/networks', CMD], { ms: 10000 }],
  ['voice_command', { ...A, verb: 'wifi_change', args: { ssid: 's', psk: 'p' } }, [CMD], { ms: 95000 }],
  ['voice_command', { ...A, verb: 'wifi_change_boat', args: { ssid: 's', psk: 'p' } }, [CMD], { ms: 95000 }],
  ['voice_command', { ...A, verb: 'wifi_list_saved' }, [CMD], { ms: 10000 }],
  ['voice_command', { ...A, verb: 'wifi_switch', args: { ssid: 's' } }, [CMD], { ms: 10000 }],
  ['voice_command', { ...A, verb: 'wifi_forget' }, [CMD], { ms: 10000 }],
  ['voice_command', { ...A, verb: 'wifi_forget_ssid', args: { ssid: 's' } }, [CMD], { ms: 10000 }],
  ['voice_command', { ...A, verb: 'wifi_set_order', args: { ssids: [] } }, [CMD], { ms: 10000 }],
  ['voice_command', { ...A, verb: 'wifi_seal_boat_network', args: { for: 'x', cert: 'c', key: 'k' } }, [CMD], { ms: 10000 }],
  ['voice_command', { ...A, verb: 'wifi_ap_password_key' }, [CMD], { ms: 10000 }],
  ['voice_command', { ...A, verb: 'wifi_ap_password_change', args: { sealed: 's' } }, [CMD], { ms: 10000 }],
  ['voice_command', { ...A, verb: 'wifi_ap_mode' }, [CMD], { ms: 10000 }],
  ['bracelet_command', { ...A, command: 'BUZZ' }, ['gw/v1/bracelet/+/result'], { ms: 40000 }],
  ['bracelet_command', { ...A, command: 'ALARM' }, ['gw/v1/bracelet/+/result'], { ms: 40000 }],
  ['bracelet_register', A, ['gw/v1/galvanicvoice/+/bracelet/register/response'], { ms: 30000 }],
  ['bracelet_unregister', A, ['gw/v1/galvanicvoice/+/bracelet/unregister/response'], { ms: 10000 }],
  ['bracelet_list', A, ['gw/v1/galvanicvoice/+/bracelet/list/response'], { ms: 10000 }],
  ['voice_register', A, ['gw/v1/galvanicvoice/+/voice/register/response'], { ms: 8000 }],
  ['voice_unregister', A, ['gw/v1/galvanicvoice/+/voice/unregister/response'], { ms: 10000 }],
];

const mqttRow = (tool: string): MqttRow => CATALOGUE.find((r) => r.tool === tool) as MqttRow;

test('RT1 each reply row declares the app filters and bound', (t) => {
  t.after(() => h.stop());
  for (const [tool, args, filters, wait] of TABLE) {
    const rule = mqttRow(tool).reply?.(args, null) ?? null;
    assert.notEqual(rule, null, `${tool} ${String(args['verb'])}`);
    assert.deepEqual([...rule!.filters], filters, `${tool} ${String(args['verb'])}`);
    assert.deepEqual(rule!.wait, wait, `${tool} ${String(args['verb'])}`);
  }
});

test('RT2 every other row and verb declares no reply', async (t) => {
  t.after(() => h.stop());
  const { VERBS } = await import('../src/commands/catalogue.js');
  const withReply = new Set(TABLE.map(([tool, a]) => (tool === 'voice_command' ? `voice_command ${String(a['verb'])}` : tool)));
  for (const row of CATALOGUE) {
    if (row.kind !== 'mqtt') continue;
    if (row.tool === 'voice_command') {
      // The verb's own reply, not voice_command's: that one is null for args the verb refuses (W4 review m2).
      for (const verb of Object.keys(VERBS)) {
        if (withReply.has(`voice_command ${verb}`)) continue;
        assert.equal(VERBS[verb]!.reply, undefined, verb);
      }
      continue;
    }
    if (withReply.has(row.tool)) continue;
    assert.equal(row.reply?.(A, null) ?? null, null, row.tool);
  }
});

test('RT3 bracelet_command waits only after BUZZ and ALARM, as the app (device_detail_screen.dart:786, :825)', (t) => {
  t.after(() => h.stop());
  for (const command of ['PAIR', 'STOP', 'BUZZ_ALARM', 'buzz', 'anything']) {
    assert.equal(mqttRow('bracelet_command').reply?.({ ...A, command }, null) ?? null, null, command);
  }
});

test('RP20 bracelet_command PAIR returns once sent: no reply, no 40 s wait', async (t) => {
  t.after(() => h.stop());
  await ready();
  const m = await client();
  t.after(() => m.close());
  const r = await call(m.client, 'bracelet_command', { mac: 'AA:BB:CC:DD:EE:FF', command: 'PAIR' });
  assert.equal(r.isError, false, JSON.stringify(r.s));
  assert.equal(r.s['sent'], true);
  assert.equal('reply' in r.s, false);
  assert.equal(waits.includes(40000), false, JSON.stringify(waits));
  assert.equal(
    h.relay.broker.subscribes.some((s) => s.includes('gw/v1/bracelet/+/result')),
    false,
  );
});

test('RP21 a relay failure during the held schedule reports the sends made, which may have been applied', async (t) => {
  t.after(() => h.stop());
  await ready();
  const m = await client();
  t.after(() => m.close());
  // The link drops when the second send reaches the relay (W4 review m1).
  voice('/param/set', (_p, n) => {
    if (n === 2) for (const ws of h.relay.sockets) ws.terminate();
  });
  const r = await call(m.client, 'voice_param_set', { voice: V, key: 'led.full_dark', value: true });
  assert.equal(r.isError, true);
  assert.notEqual(r.s['reason'], 'no_reply');
  const b = failBody(r.s);
  assert.equal(b['sent'], true, JSON.stringify(r.s));
  assert.equal(b['attempts'], 2, JSON.stringify(r.s));
  assert.equal(b['may_have_been_applied'], true, JSON.stringify(r.s));
  assert.equal(b['topic'], `gw/v1/galvanicvoice/${V}/param/set`);
});

test('RP22 a non-shadow refusal of an earlier send ends the held call: refused', async (t) => {
  t.after(() => h.stop());
  await ready();
  const m = await client();
  t.after(() => m.close());
  let first: { a_kid: string; a_ctr: number } | null = null;
  // The refusal of send 1 arrives only after send 2 is published (W4 review m3).
  voice('/param/set', (p, n) => {
    if (n === 1) first = body(p)['gw_auth'] as { a_kid: string; a_ctr: number };
    if (n === 2) {
      send(`gw/v1/galvanicvoice/${V}/authz/refusal`, { door: 'param/set', reason: 'not_member', kid: first!.a_kid, ctr: first!.a_ctr, hw: null, shadow: false });
    }
  });
  const r = await call(m.client, 'voice_param_set', { voice: V, key: 'led.full_dark', value: true });
  assert.equal(r.isError, true);
  assert.equal(r.s['reason'], 'refused', JSON.stringify(r.s));
  assert.equal((failBody(r.s)['refusal'] as { ctr: number }).ctr, first!.a_ctr);
  assert.equal(h.relay.broker.published.filter((p) => p.topic.endsWith('/param/set')).length, 2);
});

test('RP23 a send that cannot be signed after the first waits its backoff for an earlier reply (D5)', async (t) => {
  t.after(() => h.stop());
  await ready();
  const m = await client();
  t.after(() => m.close());
  voice('/param/set', (p, n) => {
    if (n !== 1) return;
    // A live /status without boot_epoch: send 2 cannot be signed (transient, notNow).
    send(`gw/v1/galvanicvoice/${V}/status`, { device_id: V, location: 'SALON', is_master: true, features: { signed_write_verify: 1 } });
    // Send 1's reply arrives during the second wait (after the first WAIT ms).
    const rid = body(p)['rid'];
    setTimeout(() => send(`gw/v1/galvanicvoice/${V}/param/resp`, { rid, results: { 'led.full_dark': { r: 'applied', v: true } } }), WAIT * 1.5);
  });
  const r = await call(m.client, 'voice_param_set', { voice: V, key: 'led.full_dark', value: true });
  assert.equal(r.isError, false, JSON.stringify(r.s));
  assert.equal(r.s['attempts'], 2);
  assert.equal(replies(r.s).length, 1);
  assert.equal(h.relay.broker.published.filter((p) => p.topic.endsWith('/param/set')).length, 1);
  assert.deepEqual(waits, [4000, 8000]);
});

test('RP24 config/resp and app_ack/resp: a payload that is not a JSON object is not the reply, as the app', async (t) => {
  t.after(() => h.stop());
  await ready();
  const m = await client();
  t.after(() => m.close());
  // config_response_handler.dart:68-69, alert_ack_response_handler.dart:86-87: no JSON object, dropped (W4 review n2).
  voice('/config/set', () => send(`gw/v1/galvanicvoice/${V}/config/resp`, 'not json'));
  const a = await call(m.client, 'voice_config_set', { voice: V, changes: { a: 1 } });
  assert.equal(a.s['reason'], 'no_reply', JSON.stringify(a.s));
  voice('/alerts/app_ack', () => send(`gw/v1/${V}/alerts/app_ack/resp`, '[1]'));
  const b = await call(m.client, 'alert_acknowledge', { voice: V, code: 'X', by: 'Piero', role: 'owner' });
  assert.equal(b.s['reason'], 'no_reply', JSON.stringify(b.s));
});

test('RP25 logs_tail: a redelivered chunk is kept once per seq, the later in the first place (chunks[seq] = log)', async (t) => {
  t.after(() => h.stop());
  await ready();
  const m = await client();
  t.after(() => m.close());
  const resp = `gw/v1/galvanicvoice/${V}/logs/tail/response`;
  voice('/logs/tail/request', (p) => {
    const id = body(p)['request_id'];
    send(resp, { request_id: id, seq: 0, total: 2, log: 'a' });
    send(resp, { request_id: id, seq: 0, total: 2, log: 'a2' });
    send(resp, { request_id: id, seq: 1, total: 2, log: 'b' });
  });
  const r = await call(m.client, 'logs_tail', { voice: V, window_s: 60 });
  assert.equal(r.isError, false, JSON.stringify(r.s));
  assert.deepEqual(
    replies(r.s).map((x) => [x.payload['seq'], x.payload['log']]),
    [
      [0, 'a2'],
      [1, 'b'],
    ],
  );
});

test('RP30 bracelet_list: only the asked Voice\'s list/response is the answer (galvanicvoice#1856)', (t) => {
  t.after(() => h.stop());
  const r = mqttRow('bracelet_list').reply!({ voice: 'GW-GV-2622-0002' }, undefined as never)!;
  const msg = (topic: string) => ({ topic, payload: Buffer.from('{"bracelets":[]}'), retained: false }) as never;
  assert.equal(r.ours(msg('gw/v1/galvanicvoice/gw-gv-2622-0002/bracelet/list/response')), true);
  assert.equal(r.ours(msg('gw/v1/galvanicvoice/gw-gv-2622-0003/bracelet/list/response')), false);
});
