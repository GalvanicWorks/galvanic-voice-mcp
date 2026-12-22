// The MCP server (W2 design §1.14).
//
// Author: Piero Zucchelli

import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';

import { LIBRARY_TOPIC, STORAGE_TOPIC } from '../src/node/wire.js';
import { FIELDS_URL, FILTERS, REST_PATHS } from '../src/tools/read.js';
import { WEATHER_PATHS } from '../src/tools/weather.js';
import { harness, masterStatus, signIn } from './helpers/harness.js';
import { call, connect } from './helpers/mcp.js';

const READ_AND_SESSION = [
  'boat_crew',
  'boat_instruments',
  'boat_live',
  'boat_performance',
  'boat_plan',
  'boat_safety',
  'boat_topic',
  'gv_select_boat',
  'gv_sign_in',
  'gv_sign_out',
  'gv_status',
  'history_alerts',
  'history_anchorages',
  'history_log_notes',
  'history_telemetry',
  'history_track',
  'history_trips',
  'maintenance_read',
  'weather_catalogue',
  'weather_forecast',
];

/** Doc 0132 §6.4 owner's commands built (WP-C6; the eleven with no app publisher are not). */
const COMMANDS = [
  'alert_acknowledge',
  'anchor_command',
  'anchor_session_fuel_set',
  'boat_record_deliver',
  'bracelet_command',
  'bracelet_list',
  'bracelet_register',
  'bracelet_unregister',
  'captain_settings_set',
  'commissioning_assign_crew',
  'commissioning_buzz',
  'commissioning_release_crew',
  'crew_acknowledge',
  'crew_add',
  'crew_merge',
  'crew_photo_set',
  'crew_presence_set',
  'crew_reminder',
  'crew_remove',
  'depth_mode_set',
  'fleet_config_set',
  'instrument_forget',
  'log_note_create',
  'log_note_delete',
  'log_note_update',
  'logs_tail',
  'maintenance_event_create',
  'maintenance_event_delete',
  'maintenance_event_update',
  'maintenance_item_create',
  'maintenance_item_delete',
  'maintenance_item_update',
  'motion_exposure_override',
  'nmea_inventory_get',
  'nmea_sources_get',
  'ota_command',
  'person_keys_deliver',
  'polar_filter_set',
  'pulse_proposal_answer',
  'rest_phone_zone',
  'routes_command',
  'sail_inventory_set',
  'sailing_state_set',
  'sync_request_snapshot',
  'telemetry_history_request',
  'voice_command',
  'voice_config_set',
  'voice_messages_set',
  'voice_param_set',
  'voice_register',
  'voice_time_set',
  'voice_unregister',
  'watch_double_set',
  'watch_schedule_set',
  'waypoints_command',
  'zonewalk_control',
];

/** Doc 0132 §6.3 (W3 C5). */
const MESSAGES = ['message_define', 'message_speak', 'message_list', 'message_delete', 'say_now'];

const EXPECTED = [...READ_AND_SESSION, ...COMMANDS, ...MESSAGES].sort();

test('SV1 tools/list is exactly the four session tools, the read tools of Doc 0132 §6.2 minus charts_official, the §6.4 commands built and the §6.3 message tools', async () => {
  const h = await harness();
  const m = await connect(h.session);
  try {
    const { tools } = await m.client.listTools();
    assert.deepEqual(tools.map((t) => t.name).sort(), EXPECTED);
  } finally {
    await m.close();
    await h.stop();
  }
});

/** The read tools whose description links docs/fields.md (W4 P4). */
const READ_TOOLS = [
  'boat_live',
  'boat_safety',
  'boat_crew',
  'boat_plan',
  'boat_performance',
  'boat_topic',
  'boat_instruments',
  'history_telemetry',
  'history_track',
  'history_trips',
  'history_anchorages',
  'history_log_notes',
  'history_alerts',
  'maintenance_read',
  'weather_forecast',
  'weather_catalogue',
  'message_list',
];
const FIELDS_MD = new URL('../../docs/fields.md', import.meta.url); // dist-test/test → repo root, as the fixtures do

async function listedTools(): Promise<{ name: string; description?: string; outputSchema?: unknown }[]> {
  const h = await harness();
  const m = await connect(h.session);
  try {
    return (await m.client.listTools()).tools;
  } finally {
    await m.close();
    await h.stop();
  }
}

test("SV-F1 every read tool's description is non-empty and links docs/fields.md", async () => {
  assert.equal(FIELDS_URL, 'https://github.com/GalvanicWorks/galvanic-voice-mcp/blob/main/docs/fields.md');
  const tools = await listedTools();
  for (const name of READ_TOOLS) {
    const t = tools.find((x) => x.name === name);
    assert.ok(t, name);
    assert.ok((t.description ?? '').length > 0, name);
    assert.ok((t.description ?? '').includes(FIELDS_URL), name);
  }
});

test('SV-F2 docs/fields.md names every FILTERS filter, every REST path and every topic message_list reads', () => {
  const md = readFileSync(FIELDS_MD, 'utf8');
  for (const group of Object.values(FILTERS)) for (const f of group) assert.ok(md.includes(`\`${f}\``), f);
  for (const p of Object.values(REST_PATHS)) assert.ok(md.includes(p), p);
  for (const p of [`${REST_PATHS.telemetry}/{type}`, `${REST_PATHS.telemetry}/{type}/latest`]) assert.ok(md.includes(p), p);
  for (const p of Object.values(WEATHER_PATHS)) assert.ok(md.includes(p), p);
  for (const topic of [LIBRARY_TOPIC, STORAGE_TOPIC]) assert.ok(md.includes(topic), topic);
});

test('SV-F3 every field row of docs/fields.md carries its source', () => {
  const lines = readFileSync(FIELDS_MD, 'utf8').split('\n');
  let rows = 0;
  lines.forEach((l, i) => {
    if (!l.startsWith('|') || l.startsWith('|---') || (lines[i + 1] ?? '').startsWith('|---')) return;
    rows++;
    const src = l.split('|')[3];
    assert.ok(src !== undefined, `line ${i + 1}: no third cell`);
    assert.ok(
      /[\w./-]+\.(h|cpp|dart|ts):\d+/.test(src) || src.includes('meaning not documented in the firmware') || src.includes('Open-Meteo'),
      `line ${i + 1}: ${l}`,
    );
  });
  assert.ok(rows > 0);
});

test('SV-F4 the descriptions state the unit traps', async () => {
  const tools = await listedTools();
  const d = (name: string): string => tools.find((x) => x.name === name)?.description ?? '';
  const traps: Record<string, string[]> = {
    boat_live: ['once per Voice', 'offset_m', 'twa_deg −180..180, negative = port'],
    boat_plan: ['fraction'],
    history_telemetry: ['per-mille', 'tenths', 'rpm/10', 'fluid', 'ignore limit', '/latest answers type system_metrics'],
    history_trips: ['apparent'],
    boat_instruments: ['Unix seconds', 'radians', 'kelvin', 'pascal', 'm/s'],
    boat_crew: ['medical_notes', 'emergency_contact'],
  };
  for (const [name, words] of Object.entries(traps)) for (const w of words) assert.ok(d(name).includes(w), `${name}: ${w}`);
  // F1: live twa_deg is signed (true_wind_apply.h:77-81); it must not be described as 0-360.
  assert.ok(!d('boat_live').includes('twa_deg 0-360'), 'boat_live: twa_deg 0-360');
  // F5: typical_awd_deg is the apparent wind's compass direction (trip_session_stats.h:69), not true wind.
  assert.ok(!/true wind\), typical_awd_deg/.test(d('history_trips')), 'history_trips: typical_awd_deg listed as true wind');
});

test('SV-F6 docs/fields.md states the reviewed meanings and carries no internal references', () => {
  const md = readFileSync(FIELDS_MD, 'utf8');
  const row = (start: string): string => md.split('\n').find((l) => l.startsWith(start)) ?? '';
  // F1: nav/state twa_deg is signed; the history wind row no longer claims nav/state differs.
  assert.match(row('| `tws_kn`, `twa_deg` |'), /−180\.\.180 from the bow, negative = port/);
  assert.ok(!row('| wind `tws_kn`, `twa_deg`, `twd_deg` |').includes('unlike nav/state'));
  // F2: instrument values are SI.
  assert.match(row('| `values{}` |'), /radians.*m\/s.*kelvin.*pascal/);
  // F3: not every telemetry type is downsampled into `limit` buckets.
  assert.match(row('| query `limit`, `offset` |'), /motion_window, motion_hull_ref, bracelet_sleep, zonewalk, coverage and reception/);
  // F4: `+` is not always a Voice id.
  assert.match(row('| `+` in a filter |'), /crew id.*MMSI/);
  // F5: typical_awd_deg is apparent.
  assert.match(row('| stats `avg_wind_kn`'), /apparent wind's compass direction/);
  // F6: /latest of system_metrics answers system_metrics.
  assert.match(row('| system_metrics '), /`\/latest` answers `system_metrics`/);
  // F7: a stale battery part is null, not absent.
  assert.match(row('| freshness |'), /null once older than 180 s/);
  // F9: 128267 is sent only while a valid depth > 0 is fresh.
  assert.match(row('| 128267 `depth_m` |'), /sent only while a valid depth > 0 is fresh/);
  // F8 / public surface: no internal issue numbers, no private commit hashes.
  assert.ok(!/#\d{2,}/.test(md), 'internal issue number');
  assert.ok(!/\bcommit [0-9a-f]{7,}\b/.test(md) && !/\b[0-9a-f]{9,40}\b/.test(md), 'commit hash');
  // F10: the history_telemetry section itself is present (REST_PATHS.telemetry alone is a prefix of other paths).
  assert.ok(md.includes('## history_telemetry:'), 'history_telemetry section');
});

test('SV-F5 no tool declares an outputSchema', async () => {
  for (const t of await listedTools()) assert.equal(t.outputSchema, undefined, t.name);
});

test('SV2 gv_status never makes a network request', async () => {
  const h = await harness();
  try {
    await signIn(h);
    masterStatus(h, 'gw-gv-2622-0002', { node_access: 1 });
    const m = await connect(h.session);
    await call(m.client, 'boat_live');
    const cloudN = h.cloud.requests.length;
    const relayN = h.relay.requests.length;
    const s = await call(m.client, 'gv_status');
    assert.equal(h.cloud.requests.length, cloudN);
    assert.equal(h.relay.requests.length, relayN);
    assert.equal(s.isError, false);
    assert.equal(s.s['signed_in'], true);
    assert.equal(s.s['transport'], 'relay');
    assert.equal(s.s['master_id'], 'gw-gv-2622-0002');
    assert.equal(s.s['third_party_apps'], 'on');
    assert.equal(s.s['can_speak'], false);
    assert.deepEqual(s.s['voices'], [{ id: 'gw-gv-2622-0002', location: 'SALON', is_master: true, features: { x: 1 } }]);
    assert.deepEqual((s.s['key'] as { label: string }).label, 'MCP connector Linux');
    // A fresh process: still no request.
    const other = h.newSession();
    const m2 = await connect(other);
    const s2 = await call(m2.client, 'gv_status');
    assert.equal(s2.s['signed_in'], true);
    assert.equal(h.cloud.requests.length, cloudN);
    assert.equal(h.relay.requests.length, relayN);
    await m2.close();
    await m.close();
  } finally {
    await h.stop();
  }
});

test('SV3 gv_sign_in sends a progress notification with the URL and the challenge; cancellation reaches the poll loop', async () => {
  const h = await harness({
    deps: { sleep: (ms, signal) => new Promise((r) => (signal.aborted ? r() : signal.addEventListener('abort', () => r(), { once: true }))) },
  });
  const m = await connect(h.session);
  try {
    h.cloud.script('nodeSignInExchange', [
      { error: { status: 'NOT_FOUND', message: 'x', details: { reason: 'unknown_or_used' } }, http: 404 },
    ]);
    const progress: { message?: string }[] = [];
    const ac = new AbortController();
    const p = m.client.callTool(
      { name: 'gv_sign_in', arguments: {} },
      {
        signal: ac.signal,
        onprogress: (pr) => {
          progress.push(pr as { message?: string });
          setTimeout(() => ac.abort(), 20);
        },
      },
    );
    await assert.rejects(p);
    assert.equal(progress.length, 1);
    const url = h.browser[0]!;
    const challenge = new URL(url).searchParams.get('c')!;
    assert.ok(progress[0]!.message!.includes(url));
    assert.ok(progress[0]!.message!.includes(challenge));
    await new Promise((r) => setTimeout(r, 100));
    const n = h.cloud.calls('nodeSignInExchange').length;
    await new Promise((r) => setTimeout(r, 100));
    assert.equal(h.cloud.calls('nodeSignInExchange').length, n, 'no exchange after the cancellation');
    assert.equal(n, 1);
    assert.equal(h.session.lastReason, 'cancelled');
  } finally {
    await m.close();
    await h.stop();
  }
});

test('(F) SV4 stdio: initialize + tools/list; every stdout line is a JSON-RPC message; log lines on stderr only', async () => {
  const dir = mkdtempSync(path.join(tmpdir(), 'gw-mcp-'));
  // An endpoint override makes the connector log one line at start.
  writeFileSync(path.join(dir, 'config.json'), JSON.stringify({ endpoints: { weatherBase: 'http://127.0.0.1:1' } }));
  const main = path.join(path.dirname(fileURLToPath(import.meta.url)), '..', 'src', 'cli.js');
  const child = spawn(process.execPath, [main], { env: { ...process.env, GW_MCP_CONFIG_DIR: dir }, stdio: ['pipe', 'pipe', 'pipe'] });
  let out = '';
  let err = '';
  child.stdout.on('data', (b: Buffer) => (out += b.toString()));
  child.stderr.on('data', (b: Buffer) => (err += b.toString()));
  try {
    const send = (o: unknown): void => {
      child.stdin.write(JSON.stringify(o) + '\n');
    };
    send({
      jsonrpc: '2.0',
      id: 1,
      method: 'initialize',
      params: { protocolVersion: '2025-06-18', capabilities: {}, clientInfo: { name: 't', version: '0' } },
    });
    const waitFor = async (id: number): Promise<void> => {
      for (let i = 0; i < 200 && !out.split('\n').some((l) => l.includes(`"id":${id}`)); i++) await new Promise((r) => setTimeout(r, 25));
    };
    await waitFor(1);
    send({ jsonrpc: '2.0', method: 'notifications/initialized' });
    send({ jsonrpc: '2.0', id: 2, method: 'tools/list' });
    await waitFor(2);
    send({ jsonrpc: '2.0', id: 3, method: 'tools/call', params: { name: 'gv_status', arguments: {} } });
    await waitFor(3);
    child.stdin.end();
    await new Promise((r) => child.once('exit', r));
    const lines = out.split('\n').filter((l) => l.length > 0);
    assert.ok(lines.length >= 3, out);
    for (const l of lines) assert.equal((JSON.parse(l) as { jsonrpc: string }).jsonrpc, '2.0', l);
    // The server reports the package's own version, found by the package's name: a rename
    // of package.json that src/server.ts does not follow would report 0.0.0.
    const init = lines.map((l) => JSON.parse(l) as { id?: number; result?: { serverInfo?: { name: string; version: string } } }).find((x) => x.id === 1);
    const pkg = JSON.parse(readFileSync(new URL('../../package.json', import.meta.url), 'utf8')) as { name: string; version: string };
    assert.equal(pkg.name, '@galvanicworks/galvanic-voice-mcp');
    assert.deepEqual(init!.result!.serverInfo, { name: 'galvanic-voice', version: pkg.version });
    const list = lines.map((l) => JSON.parse(l) as { id?: number; result?: { tools?: { name: string }[] } }).find((x) => x.id === 2);
    assert.deepEqual(list!.result!.tools!.map((t) => t.name).sort(), EXPECTED);
    const logs = err.split('\n').filter((x) => x.startsWith('[galvanic-voice-mcp]'));
    assert.ok(logs.some((l) => l.includes('endpoints.weatherBase overridden')), err);
    assert.ok(!out.includes('[galvanic-voice-mcp]'));
  } finally {
    child.kill();
    rmSync(dir, { recursive: true, force: true });
  }
});
