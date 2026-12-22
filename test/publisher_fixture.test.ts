// Doc 0132 WP-C6: every command tool builds the bytes the app's publisher
// writes, case by case, against the vendored fixture (an exact copy of the
// one galvanic test/core/services/mqtt/mcp_publisher_fixture_test.dart
// writes; see test/fixtures/PROVENANCE-publishers.md).
//
// Author: Piero Zucchelli

import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { test } from 'node:test';

import { type BuildCtx, CATALOGUE, DOC_6_4_NAMES, isRefused, row, VERBS, type Volatile } from '../src/commands/catalogue.js';

const FIXTURE = new URL('../../test/fixtures/mcp_publisher_bodies.json', import.meta.url);
const PROV = new URL('../../test/fixtures/PROVENANCE-publishers.md', import.meta.url);

// eslint-disable-next-line @typescript-eslint/no-explicit-any
type Json = any;
const fixture = (): Json => JSON.parse(readFileSync(fileURLToPath(FIXTURE), 'utf8'));

/** The fixture's volatile values, recording which names the build asked for. */
function fixed(values: Record<string, unknown>): Volatile & { used: Set<string> } {
  const used = new Set<string>();
  return {
    used,
    at<T>(name: string, _make: () => T): T {
      used.add(name);
      assert.ok(Object.prototype.hasOwnProperty.call(values, name), `build asked for volatile ${name}, absent from the case`);
      return values[name] as T;
    },
  };
}

function ctx(v: Volatile, retained: Record<string, string> = {}): BuildCtx {
  return {
    v,
    now: () => assert.fail('the clock is volatile'),
    uuid: () => assert.fail('a minted id is volatile'),
    record: null,
    fleetVersion: -1,
    last: (topic) => (topic in retained ? { text: retained[topic]!, at: 0 } : null),
  };
}

/**
 * W3 fix C6-3: fleet_config_set takes only an owner flip or reorder of the boat's retained list. The
 * fixture's two cases are flips (setDeviceStandby; publishFleetPriority with the same list), so each
 * is given the list it was flipped from: its own, with the last entry's enabled reversed.
 */
function retainedFor(c: Json): Record<string, string> {
  if (c.tool !== 'fleet_config_set') return {};
  const devices = (c.args.devices as Record<string, unknown>[]).map((e) => ({ ...e }));
  const last = devices.at(-1)!;
  last['enabled'] = last['enabled'] !== true;
  return { 'gw/v1/config/fleet': JSON.stringify({ version: 0, devices }) };
}

test('FX0 publisher fixture sha256 equals PROVENANCE-publishers.md', () => {
  const m = /^- sha256: ([0-9a-f]{64})$/m.exec(readFileSync(fileURLToPath(PROV), 'utf8'));
  assert.ok(m);
  assert.equal(createHash('sha256').update(readFileSync(fileURLToPath(FIXTURE))).digest('hex'), m[1]);
  const f = fixture();
  assert.equal(f.schema, 'gw-mcp-publisher-bodies');
  assert.equal(f.version, 1);
});

// App publishers the connector deliberately does not offer: the fixture keeps the app's cases,
// the catalogue has no row for them.
const NOT_OFFERED: Record<string, string> = {
  // galvanicvoice#1862: the Voice logs "applied" and changes nothing; parked with #1842.
  watch_double_set: 'no effect on the Voice',
};

test('FX1 every MQTT fixture case is built byte for byte', () => {
  for (const c of fixture().mqtt) {
    if (c.tool in NOT_OFFERED) continue;
    const r = row(c.tool);
    assert.ok(r && r.kind === 'mqtt', `${c.dart}: no MQTT tool ${c.tool}`);
    const args = r.input.parse(c.args) as Record<string, unknown>;
    const v = fixed(c.volatile);
    const out = r.build(args, ctx(v, retainedFor(c)));
    assert.ok(!isRefused(out), `${c.dart}: refused ${JSON.stringify(out)}`);
    assert.equal(out.topic, c.topic, `${c.dart}: topic`);
    assert.equal(Buffer.from(out.payload, 'utf8').toString('hex'), Buffer.from(c.payload, 'utf8').toString('hex'), `${c.dart}: payload\n${out.payload}\n${c.payload}`);
    assert.equal(out.qos, c.qos, `${c.dart}: qos`);
    assert.equal(out.retain, c.retain, `${c.dart}: retain`);
    assert.deepEqual([...v.used].sort(), Object.keys(c.volatile).sort(), `${c.dart}: volatile names`);
  }
});

test('FX2 every REST fixture case is built byte for byte', () => {
  for (const c of fixture().rest) {
    const r = row(c.tool);
    assert.ok(r && r.kind === 'rest', `${c.dart}: no REST tool ${c.tool}`);
    const out = r.build(r.input.parse(c.args) as Record<string, unknown>);
    assert.ok(!isRefused(out), c.dart);
    assert.equal(out.method, c.method, `${c.dart}: method`);
    assert.equal(out.path, c.path, `${c.dart}: path`);
    assert.equal(out.query, c.query, `${c.dart}: query`);
    // null (no body) is not the empty body.
    assert.equal(out.body, c.body, `${c.dart}: body`);
  }
});

test('FX3 catalogue and fixture cover each other; Doc 0132 §6.4 is exactly what is built', () => {
  const f = fixture();
  const cased = new Set<string>([...f.mqtt, ...f.rest].map((c: Json) => c.tool as string));
  for (const r of CATALOGUE) assert.ok(cased.has(r.tool), `tool ${r.tool} has no fixture case`);
  for (const t of cased) {
    if (t in NOT_OFFERED) assert.equal(row(t), undefined, `${t} is listed as not offered but is in the catalogue`);
    else assert.ok(row(t), `fixture tool ${t} not in the catalogue`);
  }
  const verbs = new Set<string>(f.mqtt.filter((c: Json) => c.tool === 'voice_command').map((c: Json) => c.args.verb as string));
  for (const v of Object.keys(VERBS)) assert.ok(verbs.has(v), `verb ${v} has no fixture case`);
  const built = new Set<string>([...CATALOGUE.map((r) => r.tool), ...Object.keys(VERBS).map((v) => `voice_command:${v}`)]);
  // Doc 0132 §6.4 and what is built are the same set (Piero, 15 Dec 2026, §13 point 13).
  const doc = new Set(DOC_6_4_NAMES);
  for (const n of doc) assert.ok(built.has(n), `${n}: in Doc 0132 §6.4, not built`);
  // voice_command itself is listed by its verbs.
  for (const n of built) if (n !== 'voice_command') assert.ok(doc.has(n), `${n}: built, not in Doc 0132 §6.4`);
});

test('FX4 a free-form integer-valued number is written as an integer (JSON.parse drops ".0")', () => {
  const r = row('watch_schedule_set')!;
  assert.ok(r.kind === 'mqtt');
  const out = r.build(r.input.parse({ schedule: { hours: 4.0, h2: 4.5 } }) as Record<string, unknown>, ctx(fixed({})));
  assert.ok(!isRefused(out));
  // The app would write 4.0; a Voice parses both as the same JSON number.
  assert.equal(out.payload, '{"hours":4,"h2":4.5}');
});
