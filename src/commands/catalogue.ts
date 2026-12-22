// Doc 0132 §6.4 owner's commands (WP-C6): one row per tool. Each row's input
// is transcribed from the app publisher named on it, and its build writes the
// topic, payload bytes, QoS and retain that publisher writes — pinned case by
// case by test/fixtures/mcp_publisher_bodies.json (FX1, FX2), produced from
// the app by galvanic test/core/services/mqtt/mcp_publisher_fixture_test.dart.
// Each row also names the case handling of its publisher: some lower-case the
// Voice id in the topic, some send it as given.
//
// Members the app derives from its clock, a counter or a minted id are taken
// through Volatile (the tests inject the fixture's values). Defaults are the
// Dart publisher's own parameter defaults, cited on the row.
//
// Doc 0132 §6.4 lists exactly what is built: the eleven entries with no app
// publisher were removed from it (Piero, 15 Dec 2026, §13 point 13).
//
// Author: Piero Zucchelli

import * as z from 'zod';

import { topicMatches } from '../boat/cache.js';
import { crewEncode, type DartValue, dartJsonEncode, dbl, fromJs } from '../write/dart_json.js';
import { WRITE_ACK_WAIT_MS } from '../write/send.js';

const APP = 'galvanic/lib/core/services';

/** The values a publisher derives from its clock, counters or minted ids (the fixture's `volatile`). */
export interface Volatile {
  at<T>(name: string, make: () => T): T;
}

export const liveVolatile: Volatile = { at: (_n, make) => make() };

export interface BuildCtx {
  v: Volatile;
  now(): number;
  uuid(): string;
  /** The Boat Record text (getBoatRecord), for boat_record_deliver. */
  record: string | null;
  /** The version the next config/fleet push carries (the retained one + 1, else 1). */
  fleetVersion: number;
  /** The text of the last message seen in this session on topic (retained or live), or null. */
  last(topic: string): { text: string; at: number } | null;
}

export interface MqttOut {
  topic: string;
  payload: string;
  qos: 0 | 1 | 2;
  retain: boolean;
}
export interface RestOut {
  method: 'POST' | 'PUT' | 'DELETE';
  path: string;
  query: string | null;
  body: string | null;
}
export type Refused = { reason: string; body?: string };

/** The answer the app waits for after this publish (W4 P1), matched as the app matches it. */
export interface Reply {
  /** The app's own subscription filters for it (mqtt_subscription_manager.dart, cited per row). */
  filters: readonly string[];
  /** The app's matcher; payload is decodePayload of the bytes. */
  ours(m: { topic: string; payload: unknown }): boolean;
  /** The answer is complete with these parts' payloads; absent = the first part. */
  done?(payloads: readonly unknown[]): boolean;
  /** One part per key: a later part with the same key replaces the earlier in its place; null or absent = a part of its own. */
  part?(payload: unknown): unknown;
  /** The app's bound, ms (one wait), or the held-write schedule. */
  wait: { ms: number } | 'held';
}

// The app's bounds for the answers (W4 P1). WRITE_ACK_WAIT_MS (src/write/send.ts) is the
// confirmed senders' 5 s, mqtt_service.dart:2580, :2613, :2651, :2691.
/** held_write_controller.dart:151 ackTimeout, :154 maxBackoff, :157 maxAttempts (ParamWriter param_writer.dart:157-159). */
export const HELD_ACK_TIMEOUT_MS = 4000;
export const HELD_MAX_BACKOFF_MS = 32000;
export const HELD_MAX_ATTEMPTS = 6;
/** held_write_controller.dart:250-254 _backoff (param_writer.dart:276-278): the wait after send n. */
export const heldBackoffMs = (attempt: number): number => Math.min(HELD_ACK_TIMEOUT_MS * 2 ** (attempt - 1), HELD_MAX_BACKOFF_MS);
const LOG_TAIL_WAIT_MS = 8000; // log_config.dart:29 kDeviceLogTimeout
const DEVICE_COMMAND_WAIT_MS = 10000; // wifi_handler.dart:556 _sendDeviceCommand default
const WIFI_CHANGE_WAIT_MS = 95000; // wifi_handler.dart:45 kWifiChangeReplyTimeout (90 + 5 s)
const BRACELET_RESULT_WAIT_MS = 40000; // mqtt_service.dart:2782 awaitBraceletResult default (bracelet_handler.dart:157)
/** The bracelet commands the app awaits a result of: braceletBuzz 'BUZZ', braceletAlarm 'ALARM' (mqtt_device_commands.dart:448-453). */
const BRACELET_WAITED: ReadonlySet<string> = new Set(['BUZZ', 'ALARM']);
const BRACELET_REGISTER_WAIT_MS = 30000; // add_pulse_screen.dart:917
const BRACELET_UNREGISTER_WAIT_MS = 10000; // mqtt_pulses_mirror_service.dart:119 _kUnregisterTimeout
const BRACELET_LIST_WAIT_MS = 10000; // galvanicvoice#1856: as unregister; the app has no bound
const VOICE_REGISTER_WAIT_MS = 8000; // device_actions.dart:235
const VOICE_UNREGISTER_WAIT_MS = 10000; // device_actions.dart:996 kVoiceUnregisterAnswerBound

export interface MqttRow {
  tool: string;
  kind: 'mqtt';
  description: string;
  input: z.ZodObject<z.ZodRawShape>;
  /** Reads the retained gw/v1/config/fleet before building. */
  fleet?: boolean;
  /** Needs the Boat Record text. */
  record?: boolean;
  /** Topics the build reads (BuildCtx.last), subscribed for the session. */
  reads?(a: Record<string, unknown>): string[];
  build(a: Record<string, unknown>, c: BuildCtx): MqttOut | Refused;
  /**
   * The answer the app waits for (W4 P1), or null. body is JSON.parse of the built (unsigned)
   * payload, null when only the filters are read (before the session).
   */
  reply?(a: Record<string, unknown>, body: unknown): Reply | null;
}
export interface RestRow {
  tool: string;
  kind: 'rest';
  description: string;
  input: z.ZodObject<z.ZodRawShape>;
  build(a: Record<string, unknown>): RestOut | Refused;
}
export type Row = MqttRow | RestRow;

// A topic level: MQTT forbids the wildcards in a published topic, and a '/'
// would address another topic.
const level = z.string().min(1).regex(/^[^/+#\u0000]+$/, 'one topic level');
const map = z.record(z.string(), z.unknown());

type M = Map<string, DartValue>;
/** An ordered map, members with value undefined left out. */
function om(...kv: [string, DartValue | undefined][]): M {
  const m: M = new Map();
  for (const [k, v] of kv) if (v !== undefined) m.set(k, v);
  return m;
}

const json = (topic: string, body: DartValue, qos: 0 | 1 | 2 = 1, retain = false): MqttOut => ({
  topic,
  payload: dartJsonEncode(body),
  qos,
  retain,
});
const crew = (topic: string, body: DartValue, retain: boolean): MqttOut => ({ topic, payload: crewEncode(body), qos: 1, retain });

/** galvanic lib/core/auth/user_model.dart:10-14 firstNameOnly. */
export function firstNameOnly(name: string): string {
  const t = name.trim();
  return t.length === 0 ? '' : (t.split(/\s+/)[0] ?? '');
}

const s = (a: Record<string, unknown>, k: string): string => a[k] as string;
const opt = <T>(a: Record<string, unknown>, k: string): T | undefined => (a[k] === undefined ? undefined : (a[k] as T));
const nonEmpty = (v: string | null | undefined): string | undefined => (v !== null && v !== undefined && v.length > 0 ? v : undefined);
const optDbl = (a: Record<string, unknown>, k: string): DartValue | undefined =>
  a[k] === undefined || a[k] === null ? undefined : dbl(a[k] as number);
const nowIso = (ms: number): string => new Date(ms).toISOString();
/** One clock reading per build, taken only when a volatile member is made (the publisher reads its clock once). */
function clock(c: BuildCtx): () => number {
  let t: number | null = null;
  return () => (t ??= c.now());
}

/** galvanic lib/core/services/ota/channel_head.dart:24 kUpdateServer. */
const UPDATE_SERVER = 'https://update.galvanicworks.com/galvanicvoice/';

/** channel_head.dart:30-33 channelBundleUrl: undefined for no channel or one that is not a plain name. */
export function channelBundleUrl(channel: string | null): string | undefined {
  return channel !== null && /^[a-z0-9_-]+$/.test(channel) ? `${UPDATE_SERVER}${channel}.raucb` : undefined;
}

/** The gw/v1 ota/status topics of a Voice: as given and lower-case (the app keys the id lower-case, ota_handler.dart:299). */
function otaStatusTopics(voice: string): string[] {
  return [...new Set([`gw/v1/galvanicvoice/${voice}/ota/status`, `gw/v1/galvanicvoice/${voice.toLowerCase()}/ota/status`])];
}

/**
 * The channel of the Voice's latest gw/v1 ota/status in this session (VoiceOtaStatus.fromJson,
 * voice_ota_status.dart:95-114: a string member, else none). An empty publish clears it (ota_handler.dart:306).
 */
function reportedChannel(c: BuildCtx, voice: string): string | null {
  let latest: { text: string; at: number } | null = null;
  for (const t of otaStatusTopics(voice)) {
    const m = c.last(t);
    if (m !== null && (latest === null || m.at >= latest.at)) latest = m;
  }
  if (latest === null || latest.text.trim().length === 0) return null;
  try {
    const j = JSON.parse(latest.text) as unknown;
    if (j === null || typeof j !== 'object' || Array.isArray(j)) return null;
    const ch = (j as Record<string, unknown>)['channel'];
    return typeof ch === 'string' ? ch : null;
  } catch {
    return null;
  }
}

const isObj = (v: unknown): v is Record<string, unknown> => v !== null && typeof v === 'object' && !Array.isArray(v);

// The answers' matchers (W4 P1), as the app matches them.
/** Topic level i, lower-cased (the app keys the Voice lower-case: config_response_handler.dart:70-74, mqtt_service.dart:1813-1815). */
const topicLevel = (topic: string, i: number): string => (topic.split('/')[i] ?? '').toLowerCase();
const member = (p: unknown, k: string): unknown => (isObj(p) ? p[k] : undefined);
const fromVoice =
  (voice: string, i: number) =>
  (m: { topic: string }): boolean =>
    topicLevel(m.topic, i) === voice.toLowerCase();
/** mqtt_pulses_mirror_service.dart:724-725. */
const macKey = (m: unknown): string | null => (typeof m === 'string' ? m.toUpperCase().replaceAll('-', ':') : null);
const lower = (v: unknown): string | null => (typeof v === 'string' ? v.toLowerCase() : null);
const CMD_RESPONSE = 'gw/v1/+/cmd/response'; // mqtt_subscription_manager.dart:238
/** A /cmd verb's cmd/response (wifi_handler.dart:399-406): command = verb, from the Voice unless any. */
const cmdReply = (voice: string, command: string, ms: number | 'held', any = false): Reply => ({
  filters: [CMD_RESPONSE],
  ours: (m) => member(m.payload, 'command') === command && (any || fromVoice(voice, 2)(m)),
  wait: ms === 'held' ? 'held' : { ms },
});
/** One reply on filter from the call's Voice at topic level i, within ms; a JSON object, as the app's handlers (config_response_handler.dart:68-69, alert_ack_response_handler.dart:86-87). */
const voiceReply = (filter: string, voice: string, i: number, ms: number): Reply => ({
  filters: [filter],
  ours: (m) => isObj(m.payload) && fromVoice(voice, i)(m),
  wait: { ms },
});

/**
 * Null when devices is one of the two lists the app's owner paths build from the boat's retained
 * gw/v1/config/fleet list (both with app_push), else why not:
 * - one Voice's `enabled` flipped, every other member and entry as retained
 *   (setDeviceStandby, mqtt_device_commands.dart:867-879, `{...entry, 'enabled': !standby}`);
 * - the retained Voices reordered, each `{device_id (lower-case), priority i+1, enabled: true,
 *   user_assigned: true}` (setVoicePriorityOrder, fleet_actions.dart:62-93).
 */
export function ownerFleetList(devices: Record<string, unknown>[], appPush: boolean, retained: string | null): string | null {
  if (!appPush) return 'an owner fleet push carries app_push true';
  let held: unknown;
  try {
    held = retained === null ? null : (JSON.parse(retained) as unknown);
  } catch {
    held = null;
  }
  const list = isObj(held) ? held['devices'] : undefined;
  if (!Array.isArray(list) || !list.every(isObj)) return 'no retained gw/v1/config/fleet list of this boat to change';
  if (devices.length !== list.length) return 'the list must hold the same Voices as the retained one';
  const enc = (v: unknown): string => dartJsonEncode(fromJs(v));
  // A flip: exactly one entry differs, and only by a boolean `enabled`.
  let flips = 0;
  let flipOk = true;
  for (let i = 0; i < list.length && flipOk; i++) {
    const was = list[i] as Record<string, unknown>;
    const now = devices[i]!;
    if (was['enabled'] === now['enabled']) {
      flipOk = enc(was) === enc(now);
    } else {
      flips++;
      flipOk = typeof now['enabled'] === 'boolean' && enc({ ...was, enabled: now['enabled'] }) === enc(now);
    }
  }
  if (flipOk && flips === 1) return null;
  // A reorder: the retained Voices, each exactly as setVoicePriorityOrder writes it.
  const ids = (l: Record<string, unknown>[]): string[] => l.map((e) => (typeof e['device_id'] === 'string' ? e['device_id'].toLowerCase() : '')).sort();
  const shaped = devices.every(
    (e, i) =>
      typeof e['device_id'] === 'string' &&
      enc(e) === enc({ device_id: e['device_id'].toLowerCase(), priority: i + 1, enabled: true, user_assigned: true }),
  );
  const same = JSON.stringify(ids(devices)) === JSON.stringify(ids(list as Record<string, unknown>[])) && new Set(ids(devices)).size === devices.length;
  if (shaped && same) return null;
  return "only one Voice's enabled flipped in the retained list, or the retained Voices reordered (enabled, user_assigned)";
}

// ---------------------------------------------------------------------------
// voice_command: gw/v1/galvanicvoice/<voice>/cmd, {"command": verb, ...args}.
// The /cmd shape is MqttDeviceCommands.commandOutgoing (mqtt_device_commands.dart:56-57);
// the verb's members, their order and defaults are those of its publisher.
// ---------------------------------------------------------------------------

interface Verb {
  args: z.ZodObject<z.ZodRawShape>;
  members(a: Record<string, unknown>, voice: string, c: BuildCtx): [string, DartValue | undefined][];
  /** The answer the app waits for (W4 P1); absent = none. */
  reply?(voice: string, body: unknown): Reply;
}

const none: Verb = { args: z.object({}).strict(), members: () => [] };
const ssid = z.string();

export const VERBS: Readonly<Record<string, Verb>> = {
  // mqtt_device_commands.dart:179 sendCheckUpdate, :258 requestStatus, :173 sendIdentify, :167 sendReboot.
  check_update: none,
  publish_status: none,
  identify: none,
  reboot: none,
  // :81 volumeOutgoing / mqtt_service.dart sendVolumeCommand: announce defaults to false.
  set_volume: {
    args: z.object({ percent: z.number().int(), announce: z.boolean().optional() }).strict(),
    members: (a) => [
      ['percent', a['percent'] as number],
      ['announce', (a['announce'] as boolean | undefined) ?? false],
    ],
    // Held, HeldConfirm.ack (mqtt_volume_controller.dart:87): only a status success confirms (:91-98).
    reply: (voice) => ({ ...cmdReply(voice, 'set_volume', 'held'), done: (ps) => ps.some((p) => member(p, 'status') === 'success') }),
  },
  // :228 sendSetBoat.
  set_boat: {
    args: z.object({ boat_uuid: z.string(), boat_name: z.string() }).strict(),
    members: (a) => [
      ['boat_uuid', s(a, 'boat_uuid')],
      ['boat_name', s(a, 'boat_name')],
    ],
  },
  // :198 sendUpdateBoat: channel and bundle_url omitted when null or empty.
  update_boat: {
    args: z
      .object({ plan_id: z.string(), channel: z.string().optional(), target_version: z.string(), bundle_url: z.string().optional() })
      .strict(),
    members: (a) => [
      ['plan_id', s(a, 'plan_id')],
      ['channel', nonEmpty(opt<string>(a, 'channel'))],
      ['target_version', s(a, 'target_version')],
      ['bundle_url', nonEmpty(opt<string>(a, 'bundle_url'))],
    ],
  },
  // :220 sendSetChannel of boat_channel_provider.dart:35-57 buildSetChannelCommand:
  // one copy per other Voice (lowercase, once each), the request id a UUID v4 (:52).
  set_channel: {
    args: z.object({ channel: z.string(), device_ids: z.array(level) }).strict(),
    members: (a, voice, c) => {
      const rid = c.v.at('request_id', () => c.uuid());
      const copy = (): M => om(['command', 'set_channel'], ['channel', s(a, 'channel')], ['request_id', rid]);
      const authority = voice.toLowerCase();
      const ids = [...new Set((a['device_ids'] as string[]).map((d) => d.toLowerCase()))].filter((d) => d !== authority);
      return [
        ['channel', s(a, 'channel')],
        ['request_id', rid],
        ['copies', ids.map((id) => om(['device_id', id], ['payload', copy()]))],
      ];
    },
  },
  // wifi_handler.dart:609 scan, :617 change, :630 change_boat, :642 seal, :672 key, :681 change,
  // :686 forget, :695 list_saved, :702 set_order, :708 forget_ssid, :713 switch, :719 ap_mode.
  // Each is answered on cmd/response by the Voice it is sent to (wifi_handler.dart:399-406), within
  // _sendDeviceCommand's 10 s (:556), 95 s for wifi_change and wifi_change_boat (:45, :623-633).
  // wifi_scan: any Voice's wifi/networks list also ends it (:512-530; mqtt_subscription_manager.dart:239).
  wifi_scan: {
    ...none,
    reply: (voice) => ({
      filters: ['gw/v1/+/wifi/networks', CMD_RESPONSE],
      ours: (m) => topicMatches('gw/v1/+/wifi/networks', m.topic) || cmdReply(voice, 'wifi_scan', DEVICE_COMMAND_WAIT_MS).ours(m),
      wait: { ms: DEVICE_COMMAND_WAIT_MS },
    }),
  },
  wifi_change: {
    args: z.object({ ssid, psk: z.string() }).strict(),
    members: (a) => [
      ['ssid', s(a, 'ssid')],
      ['psk', s(a, 'psk')],
    ],
    reply: (voice) => cmdReply(voice, 'wifi_change', WIFI_CHANGE_WAIT_MS),
  },
  wifi_change_boat: {
    args: z.object({ ssid, psk: z.string() }).strict(),
    members: (a) => [
      ['ssid', s(a, 'ssid')],
      ['psk', s(a, 'psk')],
    ],
    reply: (voice) => cmdReply(voice, 'wifi_change_boat', WIFI_CHANGE_WAIT_MS),
  },
  wifi_seal_boat_network: {
    args: z.object({ for: z.string(), cert: z.string(), key: z.string() }).strict(),
    members: (a) => [
      ['for', s(a, 'for')],
      ['cert', s(a, 'cert')],
      ['key', s(a, 'key')],
    ],
    reply: (voice) => cmdReply(voice, 'wifi_seal_boat_network', DEVICE_COMMAND_WAIT_MS),
  },
  wifi_ap_password_key: { ...none, reply: (voice) => cmdReply(voice, 'wifi_ap_password_key', DEVICE_COMMAND_WAIT_MS) },
  wifi_ap_password_change: {
    args: z.object({ sealed: z.string() }).strict(),
    members: (a) => [['sealed', s(a, 'sealed')]],
    reply: (voice) => cmdReply(voice, 'wifi_ap_password_change', DEVICE_COMMAND_WAIT_MS),
  },
  wifi_forget: { ...none, reply: (voice) => cmdReply(voice, 'wifi_forget', DEVICE_COMMAND_WAIT_MS) },
  wifi_list_saved: { ...none, reply: (voice) => cmdReply(voice, 'wifi_list_saved', DEVICE_COMMAND_WAIT_MS) },
  wifi_set_order: {
    args: z.object({ ssids: z.array(z.string()) }).strict(),
    members: (a) => [['ssids', a['ssids'] as string[]]],
    reply: (voice) => cmdReply(voice, 'wifi_set_order', DEVICE_COMMAND_WAIT_MS),
  },
  wifi_forget_ssid: {
    args: z.object({ ssid }).strict(),
    members: (a) => [['ssid', s(a, 'ssid')]],
    reply: (voice) => cmdReply(voice, 'wifi_forget_ssid', DEVICE_COMMAND_WAIT_MS),
  },
  wifi_switch: {
    args: z.object({ ssid }).strict(),
    members: (a) => [['ssid', s(a, 'ssid')]],
    reply: (voice) => cmdReply(voice, 'wifi_switch', DEVICE_COMMAND_WAIT_MS),
  },
  // :719 sendApMode({enable = true}), sent with no target: any Voice's answer ends it (:309-313, :402-406).
  wifi_ap_mode: {
    args: z.object({ enable: z.boolean().optional() }).strict(),
    members: (a) => [['enable', (a['enable'] as boolean | undefined) ?? true]],
    reply: (voice) => cmdReply(voice, 'wifi_ap_mode', DEVICE_COMMAND_WAIT_MS, true),
  },
};

const verbNames = Object.keys(VERBS) as [string, ...string[]];

// ---------------------------------------------------------------------------
// anchor_command: gw/v1/galvanicvoice/local/anchor/command (mqtt_device_commands.dart:467-593).
// ---------------------------------------------------------------------------

const alarmKn = z.object({ enabled: z.boolean(), alarm_kn: z.number() }).strict();
const ANCHOR_ACTIONS = [
  'drop',
  'weigh',
  'retrieve',
  'set_chain',
  'set_position',
  'set_buoy',
  'set_state',
  'prevent_auto_anchoring',
  'set_scope_ratio',
  'set_anchor_alarms',
  'set_chain_props',
] as const;

function anchorBody(a: Record<string, unknown>): M | Refused {
  const act = s(a, 'action');
  const need = (...k: string[]): Refused | null => {
    const miss = k.filter((x) => a[x] === undefined || a[x] === null);
    return miss.length > 0 ? { reason: 'bad_args', body: `${act} needs ${miss.join(', ')}` } : null;
  };
  const sub = (k: string, f: (o: Record<string, unknown>) => [string, DartValue][]): DartValue | undefined => {
    const o = a[k] as Record<string, unknown> | undefined;
    return o === undefined ? undefined : om(...f(o));
  };
  switch (act) {
    case 'drop':
    case 'weigh':
    case 'retrieve':
      return om(['action', act]);
    case 'set_chain': {
      // galvanicvoice#1854: the Voice refuses 0 and below without an answer (main.cpp set_chain,
      // "Invalid chain length"); refused here, with the reason, as the app does since #1847.
      const miss = need('length_m');
      if (miss !== null) return miss;
      const l = a['length_m'] as number;
      if (!(l > 0)) return { reason: 'bad_args', body: `set_chain needs length_m above 0 (got ${l}); the Voice ignores 0 and below` };
      return om(['action', act], ['length_m', dbl(l)]);
    }
    case 'set_position':
      return (
        need('lat', 'lon') ??
        om(['action', act], ['lat', dbl(a['lat'] as number)], ['lon', dbl(a['lon'] as number)], ['radius_m', optDbl(a, 'radius_m')])
      );
    case 'set_buoy':
      return need('enabled') ?? om(['action', act], ['enabled', a['enabled'] as boolean]);
    case 'set_state':
      return need('state') ?? om(['action', act], ['state', s(a, 'state')]);
    case 'prevent_auto_anchoring': {
      // durationMinutes = 720 by default; omitted when <= 0 (:534-539).
      const d = (a['duration_minutes'] as number | undefined) ?? 720;
      return need('enabled') ?? om(['action', act], ['enabled', a['enabled'] as boolean], ['duration_minutes', d > 0 ? d : undefined]);
    }
    case 'set_scope_ratio':
      return need('scope_ratio') ?? om(['action', act], ['scope_ratio', dbl(a['scope_ratio'] as number)]);
    case 'set_anchor_alarms':
      return om(
        ['action', act],
        ['wind_speed', sub('wind_speed', (o) => [['enabled', o['enabled'] as boolean], ['alarm_kn', dbl(o['alarm_kn'] as number)]])],
        ['pressure', sub('pressure', (o) => [['enabled', o['enabled'] as boolean], ['alarm_hpa_3h', dbl(o['alarm_hpa_3h'] as number)]])],
        [
          'swing_angle',
          sub('swing_angle', (o) => [
            ['enabled', o['enabled'] as boolean],
            ['port_deg', dbl(o['port_deg'] as number)],
            ['stbd_deg', dbl(o['stbd_deg'] as number)],
          ]),
        ],
        ['depth', sub('depth', (o) => [['enabled', o['enabled'] as boolean], ['min_m', dbl(o['min_m'] as number)]])],
        ['harbour_wind', sub('harbour_wind', (o) => [['enabled', o['enabled'] as boolean], ['alarm_kn', dbl(o['alarm_kn'] as number)]])],
      );
    case 'set_chain_props':
      return (
        need('chain_size_mm', 'stainless') ??
        om(['action', act], ['chain_size_mm', a['chain_size_mm'] as number], ['stainless', a['stainless'] as boolean])
      );
    default:
      return { reason: 'bad_args', body: `unknown action ${act}` };
  }
}

// ---------------------------------------------------------------------------
// The rows.
// ---------------------------------------------------------------------------

const isRefused = (x: unknown): x is Refused => typeof x === 'object' && x !== null && 'reason' in x && !(x instanceof Map);

/** ParamWriter's registered keys (param_spec_registry.dart:46-49), booleans. */
export const PARAM_KEYS = ['led.full_dark', 'led.single_idle'] as const;

/** Its telemetry counter (mqtt_device_commands.dart:709-710 `_telemetryRequestCounter`), per process as in the app. */
let telemetryCounter = 0;

const CREW_ROLES = ['crew', 'captain', 'passenger'] as const;

export const CATALOGUE: readonly Row[] = [
  {
    tool: 'voice_command',
    kind: 'mqtt',
    description:
      'Send a command to one Galvanic Voice, as the app does (gw/v1/galvanicvoice/<voice>/cmd). verb and args as the app sends them. ' +
      "set_volume is sent again as the app does when unconfirmed (after 4, 8, 16, 32, 32 s; up to 6 sends, no_reply 32 s after the last) and returns the Voice's cmd/response; " +
      'wifi_change and wifi_change_boat wait up to 95 s, the other wifi verbs up to 10 s, for the cmd/response (wifi_scan also for a wifi/networks list), and return it, or no_reply. ' +
      'Other verbs return once sent; update_boat is answered on gw/v1/<voice>/cmd/response with its plan_id, which the app awaits with no time limit.',
    input: z.object({ voice: level, verb: z.enum(verbNames), args: map.optional() }),
    build(a, c) {
      const verb = VERBS[s(a, 'verb')]!;
      const p = verb.args.safeParse(a['args'] ?? {});
      if (!p.success) return { reason: 'bad_args', body: p.error.message };
      const voice = s(a, 'voice');
      return json(`gw/v1/galvanicvoice/${voice}/cmd`, om(['command', s(a, 'verb')], ...verb.members(p.data, voice, c)));
    },
    reply(a, body) {
      const verb = VERBS[String(a['verb'])];
      if (verb?.reply === undefined || !verb.args.safeParse(a['args'] ?? {}).success) return null;
      return verb.reply(s(a, 'voice'), body);
    },
  },
  {
    tool: 'voice_config_set',
    kind: 'mqtt',
    description:
      "Write config keys on a Voice (…/config/set), as the app's captain and vessel settings do. " +
      "Waits up to 5 s, as the app, for the Voice's …/config/resp and returns it as received, or no_reply. " +
      'config/resp comes from the network service only: a key another service applies is answered "No valid fields found" even when applied.',
    // mqtt_device_commands.dart:281 sendCaptainConfigUpdate (+ :236 location, :363 ignore rule, :401 source).
    input: z.object({ voice: level, changes: map }),
    build: (a) => json(`gw/v1/galvanicvoice/${s(a, 'voice')}/config/set`, fromJs(a['changes'])),
    // mqtt_subscription_manager.dart:310; config_response_handler.dart:74, mqtt_service.dart:2580-2585.
    reply: (a) => voiceReply('gw/v1/galvanicvoice/+/config/resp', s(a, 'voice'), 3, WRITE_ACK_WAIT_MS),
  },
  {
    tool: 'voice_param_set',
    kind: 'mqtt',
    description:
      "Set one registered Voice parameter (…/param/set), as the app's ParamWriter does. " +
      "Sent again as the app does when unanswered (same rid, after 4, 8, 16, 32, 32 s; up to 6 sends, no_reply 32 s after the last), and returns the Voice's …/param/resp.",
    // param_writer.dart:245-249 {"rid","set":{key:value}}; mqtt_service.dart:466-472, Voice lower-cased (:204).
    input: z.object({ voice: level, key: z.enum(PARAM_KEYS), value: z.boolean() }),
    build: (a, c) =>
      json(
        `gw/v1/galvanicvoice/${s(a, 'voice').toLowerCase()}/param/set`,
        om(['rid', c.v.at('rid', () => c.uuid())], ['set', om([s(a, 'key'), a['value'] as boolean])]),
      ),
    // mqtt_subscription_manager.dart:324; param_writer.dart:296-307: this Voice, this rid, a result for the key.
    reply: (a, body) => ({
      filters: ['gw/v1/galvanicvoice/+/param/resp'],
      ours: (m) =>
        fromVoice(s(a, 'voice'), 3)(m) && member(m.payload, 'rid') === member(body, 'rid') && isObj(member(member(m.payload, 'results'), s(a, 'key'))),
      wait: 'held',
    }),
  },
  {
    tool: 'voice_time_set',
    kind: 'mqtt',
    description: "Send this computer's clock to a Voice (…/time/set), as the app does.",
    // mqtt_device_commands.dart:246-255; the Voice prefers timestamp_ms (firmware mqtt_client.h handle_time_sync).
    input: z.object({ voice: level }),
    build(a, c) {
      const now = clock(c);
      return json(
        `gw/v1/galvanicvoice/${s(a, 'voice')}/time/set`,
        om(['utc', c.v.at('utc', () => nowIso(now()))], ['source', 'app'], ['timestamp_ms', c.v.at('timestamp_ms', () => now())]),
      );
    },
  },
  {
    tool: 'captain_settings_set',
    kind: 'mqtt',
    description:
      "Change the captain on the master (…/settings/captain/set), as the app does. Waits up to 5 s, as the app, for the …/settings/captain/set/response carrying its req_id and returns it as received, or no_reply.",
    // mqtt_device_commands.dart:316-343; req_id = by_uid + "_" + microseconds (mqtt_service.dart:2685); Voice lower-cased (:2691).
    input: z.object({ voice: level, op: z.string(), by_uid: z.string(), captain_uid: z.string().optional(), captain_name: z.string().optional() }),
    build: (a, c) =>
      json(
        `gw/v1/galvanicvoice/${s(a, 'voice').toLowerCase()}/settings/captain/set`,
        om(
          ['op', s(a, 'op')],
          ['captain_uid', opt<string>(a, 'captain_uid')],
          ['captain_name', opt<string>(a, 'captain_name')],
          ['by_uid', s(a, 'by_uid')],
          ['req_id', c.v.at('req_id', () => `${s(a, 'by_uid')}_${c.now() * 1000}`)],
        ),
      ),
    // mqtt_subscription_manager.dart:297; mqtt_service.dart:2691-2696: this req_id, any Voice.
    reply: (_a, body) => ({
      filters: ['gw/v1/galvanicvoice/+/settings/captain/set/response'],
      ours: (m) => member(m.payload, 'req_id') === member(body, 'req_id'),
      wait: { ms: WRITE_ACK_WAIT_MS },
    }),
  },
  {
    tool: 'person_keys_deliver',
    kind: 'mqtt',
    description: 'Hand a person-key attestation to the boat authority (…/settings/person_keys), as the app\'s courier does.',
    // person_keys.dart:303-307.
    input: z.object({ voice: level, key_att: z.string() }),
    build: (a) => json(`gw/v1/galvanicvoice/${s(a, 'voice').toLowerCase()}/settings/person_keys`, om(['key_att', s(a, 'key_att')])),
  },
  {
    tool: 'boat_record_deliver',
    kind: 'mqtt',
    record: true,
    description:
      "Hand the boat's signed Boat Record, as the cloud serves it, to a Voice (…/boat_record/deliver). Returns once sent. The Voice reports the outcome on its own broker (…/boat_record/result), not retained.",
    // mqtt_service.dart:2216-2223: the record's exact text, QoS 1.
    input: z.object({ voice: level }),
    build(a, c) {
      const record = c.v.at('record', () => c.record);
      if (record === null) return { reason: 'no_record' };
      return { topic: `gw/v1/galvanicvoice/${s(a, 'voice').toLowerCase()}/boat_record/deliver`, payload: record, qos: 1, retain: false };
    },
  },
  {
    tool: 'voice_messages_set',
    kind: 'mqtt',
    description:
      "Write the captain's Voice-message switches on the master (…/voice_messages/set), as the app does. Waits up to 5 s, as the app, for the Voice's …/voice_messages/resp carrying its rid and returns it as received, or no_reply.",
    // mqtt_service.dart:2639-2650; voice_messages.dart:535-572 (until_ms only with off_until).
    input: z.object({
      voice: level,
      by_uid: z.string().optional(),
      set: z.array(
        z
          .object({ scope: z.string(), name: z.string(), state: z.enum(['on', 'off', 'off_until']), until_ms: z.number().int().optional() })
          .strict(),
      ),
    }),
    build: (a, c) =>
      json(
        `gw/v1/galvanicvoice/${s(a, 'voice').toLowerCase()}/voice_messages/set`,
        om(
          ['rid', c.v.at('rid', () => c.uuid())],
          ['by_uid', nonEmpty(opt<string>(a, 'by_uid'))],
          ['sent_ms', c.v.at('sent_ms', () => c.now())],
          [
            'set',
            (a['set'] as Record<string, unknown>[]).map((e) =>
              om(
                ['scope', s(e, 'scope')],
                ['name', s(e, 'name')],
                ['state', s(e, 'state')],
                ['until_ms', e['state'] === 'off_until' ? opt<number>(e, 'until_ms') : undefined],
              ),
            ),
          ],
        ),
      ),
    // mqtt_subscription_manager.dart:340; mqtt_service.dart:2651-2656: this Voice, this rid.
    reply: (a, body) => ({
      filters: ['gw/v1/galvanicvoice/+/voice_messages/resp'],
      ours: (m) => fromVoice(s(a, 'voice'), 3)(m) && member(m.payload, 'rid') === member(body, 'rid'),
      wait: { ms: WRITE_ACK_WAIT_MS },
    }),
  },
  {
    tool: 'logs_tail',
    kind: 'mqtt',
    description:
      "Ask a Voice for its log of the last window_s seconds (…/logs/tail/request), as the app's support log does. " +
      "Waits up to 8 s, as the app, for every part of the Voice's …/logs/tail/response carrying its request_id and returns the parts as received, or no_reply with the parts received.",
    // mqtt_device_commands.dart:763-777; timestamps in epoch seconds.
    input: z.object({ voice: level, window_s: z.number().int().positive() }),
    build(a, c) {
      const now = clock(c);
      const voice = s(a, 'voice');
      return json(
        `gw/v1/galvanicvoice/${voice}/logs/tail/request`,
        om(
          ['request_id', c.v.at('request_id', () => `logs_${voice}_${now()}`)],
          ['from_ts', c.v.at('from_ts', () => Math.trunc((now() - (a['window_s'] as number) * 1000) / 1000))],
          ['to_ts', c.v.at('to_ts', () => Math.trunc(now() / 1000))],
        ),
      );
    },
    // mqtt_subscription_manager.dart:412; mqtt_service.dart:2088-2117: this request_id, any Voice;
    // complete on a status "error" part, or once `total` (of the first part, default 1) distinct
    // `seq` (default 0) have landed (_LogReassembly.isComplete :130).
    reply: (_a, body) => ({
      filters: ['gw/v1/galvanicvoice/+/logs/tail/response'],
      ours: (m) => member(m.payload, 'request_id') === member(body, 'request_id'),
      done: (ps) => {
        if (ps.some((p) => member(p, 'status') === 'error')) return true;
        const num = (v: unknown, d: number): number => (typeof v === 'number' ? Math.trunc(v) : d);
        const total = num(member(ps[0], 'total'), 1);
        return new Set(ps.map((p) => num(member(p, 'seq'), 0))).size >= total;
      },
      // :2108 reassembly.chunks[seq] = log: one chunk per seq, a redelivery replaces it; the error part is its own.
      part: (p) => (member(p, 'status') === 'error' ? null : typeof member(p, 'seq') === 'number' ? Math.trunc(member(p, 'seq') as number) : 0),
      wait: { ms: LOG_TAIL_WAIT_MS },
    }),
  },
  {
    tool: 'telemetry_history_request',
    kind: 'mqtt',
    description:
      'Ask a Voice for a telemetry history (wind, bracelet, system_metrics, alerts), as the app does. ' +
      'Returns once sent. The Voice answers on gw/v1/galvanicvoice/<voice>/telemetry/<type>/history/response, not retained, and only when from > 0 and to > from (firmware mqtt_publisher.cpp:597-610). wind without from asks for the last hour; system_metrics is served as type metrics. The alerts request is not answered: the Voice has no alerts history over MQTT (use history_alerts). The app reads these histories over REST (history_telemetry).',
    // mqtt_device_commands.dart:713 wind, :728 bracelet, :742 system_metrics, :806 alerts; defaults theirs.
    input: z.object({
      voice: level,
      kind: z.enum(['wind', 'bracelet', 'system_metrics', 'alerts']),
      from: z.number().int().optional(),
      to: z.number().int().optional(),
      limit: z.number().int().optional(),
      mac: z.string().optional(),
      lookback_ms: z.number().int().optional(),
      max_points: z.number().int().optional(),
      offset: z.number().int().optional(),
      unacknowledged_only: z.boolean().optional(),
    }),
    build(a, c) {
      const now = clock(c);
      const t = (k: string): string => `gw/v1/galvanicvoice/${s(a, 'voice')}/telemetry/${k}/history/request`;
      switch (a['kind']) {
        case 'wind':
          return json(
            t('wind'),
            om(
              ['request_id', c.v.at('request_id', () => `telemetry_${++telemetryCounter}_${now()}`)],
              // #1810: the Voice rejects a request with no from; the app defaults it to the last hour.
              ['from', opt<number>(a, 'from') ?? c.v.at('from', () => now() - 3_600_000)],
              ['to', opt<number>(a, 'to')],
              ['limit', opt<number>(a, 'limit') ?? 1000],
            ),
          );
        case 'bracelet': {
          const mac = opt<string>(a, 'mac');
          if (mac === undefined) return { reason: 'bad_args', body: 'bracelet needs mac' };
          const lookback = opt<number>(a, 'lookback_ms') ?? 3_600_000;
          return json(
            t('bracelet'),
            om(
              ['request_id', c.v.at('request_id', () => `bracelet_${mac.replaceAll(':', '_')}_${now()}`)],
              ['parameter', 'bracelet'],
              ['mac', mac],
              // #1810: from/to/limit are the keys the Voice reads (firmware mqtt_publisher.cpp:597-600).
              ['from', c.v.at('from', () => now() - lookback)],
              ['to', c.v.at('to', () => now())],
              ['limit', opt<number>(a, 'max_points') ?? 500],
            ),
          );
        }
        case 'system_metrics': {
          const lookback = opt<number>(a, 'lookback_ms') ?? 86_400_000;
          return json(
            // #1810: served as type metrics (firmware mqtt_publisher.cpp:932).
            t('metrics'),
            om(
              ['request_id', c.v.at('request_id', () => `system_metrics_${now()}`)],
              ['parameter', 'system_metrics'],
              ['from', c.v.at('from', () => now() - lookback)],
              ['to', c.v.at('to', () => now())],
              ['limit', opt<number>(a, 'max_points') ?? 500],
            ),
          );
        }
        default:
          return json(
            t('alerts'),
            om(
              ['request_id', c.v.at('request_id', () => `alerts_${now()}`)],
              ['parameter', 'alerts'],
              ['offset', opt<number>(a, 'offset') ?? 0],
              ['limit', opt<number>(a, 'limit') ?? 50],
              ['unacknowledged_only', opt<boolean>(a, 'unacknowledged_only') ?? false],
            ),
          );
      }
    },
  },
  {
    tool: 'anchor_command',
    kind: 'mqtt',
    description: 'Anchor watch commands (drop, weigh, chain, position, alarms…), as the app sends them to the boat.',
    input: z.object({
      action: z.enum(ANCHOR_ACTIONS),
      length_m: z.number().optional(),
      lat: z.number().optional(),
      lon: z.number().optional(),
      radius_m: z.number().optional(),
      enabled: z.boolean().optional(),
      state: z.string().optional(),
      duration_minutes: z.number().int().optional(),
      scope_ratio: z.number().optional(),
      wind_speed: alarmKn.optional(),
      pressure: z.object({ enabled: z.boolean(), alarm_hpa_3h: z.number() }).strict().optional(),
      swing_angle: z.object({ enabled: z.boolean(), port_deg: z.number(), stbd_deg: z.number() }).strict().optional(),
      depth: z.object({ enabled: z.boolean(), min_m: z.number() }).strict().optional(),
      harbour_wind: alarmKn.optional(),
      chain_size_mm: z.number().int().optional(),
      stainless: z.boolean().optional(),
    }),
    build(a) {
      const b = anchorBody(a);
      return isRefused(b) ? b : json('gw/v1/galvanicvoice/local/anchor/command', b);
    },
  },
  {
    tool: 'depth_mode_set',
    kind: 'mqtt',
    description: 'Depth announcements on or off (gw/v1/galvanicvoice/local/depth_mode), as the app does.',
    // mqtt_device_commands.dart:597-598.
    input: z.object({ enabled: z.boolean() }),
    build: (a) => json('gw/v1/galvanicvoice/local/depth_mode', om(['enabled', a['enabled'] as boolean])),
  },
  {
    tool: 'crew_reminder',
    kind: 'mqtt',
    description: "One crew member's watch reminder on or off (gw/v1/<voice>/reminder/crew/<crew_id>).",
    // mqtt_device_commands.dart:427-432.
    input: z.object({ voice: level, crew_id: level, enabled: z.boolean() }),
    build: (a) =>
      json(`gw/v1/${s(a, 'voice')}/reminder/crew/${s(a, 'crew_id')}`, om(['enabled', a['enabled'] as boolean], ['changed_by', 'app'])),
  },
  {
    tool: 'nmea_inventory_get',
    kind: 'mqtt',
    description:
      'Ask a Voice to publish its NMEA PGN inventory (gw/v1/<voice>/nmea/inventory/get). Returns once sent. The Voice publishes the inventory retained on gw/v1/<voice>/status/nmea/pgn_inventory; read it with boat_topic.',
    // mqtt_device_commands.dart:799-803.
    input: z.object({ voice: level }),
    build: (a) => json(`gw/v1/${s(a, 'voice')}/nmea/inventory/get`, om()),
  },
  {
    tool: 'nmea_sources_get',
    kind: 'mqtt',
    description:
      "Ask the master's NMEA service for the live instrument-source state (…/nmea/sources/get). Returns once sent. The Voice answers on gw/v1/galvanicvoice/<voice>/nmea/sources, not retained.",
    // mqtt_device_commands.dart:423-424.
    input: z.object({ voice: level }),
    build: (a) => json(`gw/v1/galvanicvoice/${s(a, 'voice')}/nmea/sources/get`, om()),
  },
  {
    tool: 'alert_acknowledge',
    kind: 'mqtt',
    description:
      "Acknowledge one standing alert on the master (gw/v1/<voice>/alerts/app_ack), as the app does. Waits up to 5 s, as the app, for the Voice's …/alerts/app_ack/resp and returns it as received, or no_reply.",
    // mqtt_device_commands.dart:292-311.
    input: z.object({ voice: level, code: z.string(), by: z.string(), role: z.string(), uid: z.string().optional() }),
    build: (a, c) =>
      json(
        `gw/v1/${s(a, 'voice')}/alerts/app_ack`,
        om(
          ['code', s(a, 'code')],
          ['by', s(a, 'by')],
          ['role', s(a, 'role')],
          ['uid', nonEmpty(opt<string>(a, 'uid'))],
          ['ts', c.v.at('ts', () => c.now())],
        ),
      ),
    // mqtt_subscription_manager.dart:320; alert_ack_response_handler.dart:93-97, mqtt_service.dart:2613-2618.
    reply: (a) => voiceReply('gw/v1/+/alerts/app_ack/resp', s(a, 'voice'), 2, WRITE_ACK_WAIT_MS),
  },
  {
    tool: 'bracelet_command',
    kind: 'mqtt',
    description:
      "A command to one Pulse bracelet (gw/v1/bracelet/<mac>/command): PAIR, BUZZ, ALARM, BUZZ_ALARM, STOP… BUZZ and ALARM wait up to 40 s, as the app, for the bracelet's gw/v1/bracelet/<mac>/result and return it as received, or no_reply; other commands return once sent, as the app (the Voice answers STOP and BUZZ_ALARM on the same topic, PAIR not at all).",
    // mqtt_device_commands.dart:439-440: durationMs = 2000 by default.
    input: z.object({ mac: level, command: z.string(), duration_ms: z.number().int().optional() }),
    build: (a) =>
      json(`gw/v1/bracelet/${s(a, 'mac')}/command`, om(['type', s(a, 'command')], ['duration_ms', opt<number>(a, 'duration_ms') ?? 2000])),
    // mqtt_subscription_manager.dart:283; bracelet_handler.dart:194-210: the mac level as given. The app
    // waits only after BUZZ and ALARM (device_detail_screen.dart:786-787, :825-826; mqtt_device_commands.dart:448-453).
    reply: (a) =>
      BRACELET_WAITED.has(s(a, 'command'))
        ? {
            filters: ['gw/v1/bracelet/+/result'],
            ours: (m) => (m.topic.split('/')[3] ?? '') === s(a, 'mac'),
            wait: { ms: BRACELET_RESULT_WAIT_MS },
          }
        : null,
  },
  {
    tool: 'bracelet_list',
    kind: 'mqtt',
    description:
      "Ask the master for its registered Pulse bracelets (…/bracelet/list/request). Waits up to 10 s for that Voice's …/bracelet/list/response (not retained) and returns it as received, or no_reply.",
    // commissioning_handler.dart:589-591, QoS 0 (mqtt_service.dart _publishWithResult).
    input: z.object({ voice: level }),
    build: (a) => json(`gw/v1/galvanicvoice/${s(a, 'voice')}/bracelet/list/request`, om(), 0),
    // galvanicvoice#1856: the Voice answers under its own id (commissioning.cpp:1122); the app
    // waits on the screen with no bound (add_pulse_screen.dart:401-413), the 10 s are unregister's.
    reply: (a) => ({
      filters: ['gw/v1/galvanicvoice/+/bracelet/list/response'],
      ours: (m) => lower(m.topic.split('/')[3]) === lower(a['voice']),
      wait: { ms: BRACELET_LIST_WAIT_MS },
    }),
  },
  {
    tool: 'bracelet_register',
    kind: 'mqtt',
    description:
      "Register a Pulse bracelet with the master (…/bracelet/register). Waits up to 30 s, as the app, for the master's …/bracelet/register/response for this mac and returns it as received, or no_reply.",
    // commissioning_handler.dart:602-609, :151-162 (QoS 0).
    input: z.object({ voice: level, mac: z.string(), serial: z.string() }),
    build: (a, c) =>
      json(
        `gw/v1/galvanicvoice/${s(a, 'voice')}/bracelet/register`,
        om(['mac', s(a, 'mac')], ['serial', s(a, 'serial')], ['registered_at', c.v.at('registered_at', () => nowIso(c.now()))]),
        0,
      ),
    // mqtt_subscription_manager.dart:284; add_pulse_screen.dart:864: the mac compared lower-cased.
    reply: (a) => ({
      filters: ['gw/v1/galvanicvoice/+/bracelet/register/response'],
      ours: (m) => lower(member(m.payload, 'mac')) === lower(a['mac']),
      wait: { ms: BRACELET_REGISTER_WAIT_MS },
    }),
  },
  {
    tool: 'bracelet_unregister',
    kind: 'mqtt',
    description:
      "Unregister a Pulse bracelet from the master (…/bracelet/unregister). Waits up to 10 s, as the app, for the master's …/bracelet/unregister/response for this mac and returns it as received, or no_reply.",
    // commissioning_handler.dart:612-615.
    input: z.object({ voice: level, mac: z.string() }),
    build: (a) => json(`gw/v1/galvanicvoice/${s(a, 'voice')}/bracelet/unregister`, om(['mac', s(a, 'mac')]), 0),
    // mqtt_subscription_manager.dart:285; mqtt_pulses_mirror_service.dart:597-599: the macs keyed alike.
    reply: (a) => ({
      filters: ['gw/v1/galvanicvoice/+/bracelet/unregister/response'],
      ours: (m) => macKey(member(m.payload, 'mac')) === macKey(a['mac']),
      wait: { ms: BRACELET_UNREGISTER_WAIT_MS },
    }),
  },
  ...(['register', 'unregister'] as const).map(
    (op): MqttRow => ({
      tool: `voice_${op}`,
      kind: 'mqtt',
      description:
        `${op === 'register' ? 'Add' : 'Remove'} a Voice ${op === 'register' ? 'to' : 'from'} the boat through the master (…/voice/${op}). ` +
        `Waits up to ${(op === 'register' ? VOICE_REGISTER_WAIT_MS : VOICE_UNREGISTER_WAIT_MS) / 1000} s, as the app, for the master's …/voice/${op}/response for this target and returns it as received, or no_reply.` +
        (op === 'register' ? ' Sent once: a reply naming another registration is returned, to call again with reg_epoch and reg_count.' : ''),
      // commissioning_handler.dart:562-569 payload, :623-650; reg_epoch and reg_count both or neither.
      input: z.object({ voice: level, target: z.string(), reg_epoch: z.string().optional(), reg_count: z.number().int().optional() }),
      build(a) {
        const named = a['reg_epoch'] !== undefined && a['reg_count'] !== undefined;
        return json(
          `gw/v1/galvanicvoice/${s(a, 'voice')}/voice/${op}`,
          om(
            ['device_id', s(a, 'target')],
            ['reg_epoch', named ? s(a, 'reg_epoch') : undefined],
            ['reg_count', named ? (a['reg_count'] as number) : undefined],
          ),
          0,
        );
      },
      // mqtt_subscription_manager.dart:290-291; device_actions.dart:241-242 (register, :235 bound),
      // :1067-1068 (unregister, :996 bound): device_id compared lower-cased, any master.
      reply: (a) => ({
        filters: [`gw/v1/galvanicvoice/+/voice/${op}/response`],
        ours: (m) => lower(member(m.payload, 'device_id')) === lower(a['target']),
        wait: { ms: op === 'register' ? VOICE_REGISTER_WAIT_MS : VOICE_UNREGISTER_WAIT_MS },
      }),
    }),
  ),
  {
    tool: 'commissioning_buzz',
    kind: 'mqtt',
    description: 'Buzz a Pulse bracelet through a Voice (gw/v1/commissioning/buzz).',
    // commissioning_handler.dart:358-361: ring_type = 6 by default (1 beep).
    input: z.object({ mac: z.string(), ring_type: z.number().int().optional() }),
    build: (a) => json('gw/v1/commissioning/buzz', om(['mac', s(a, 'mac')], ['ring_type', opt<number>(a, 'ring_type') ?? 6]), 0),
  },
  {
    tool: 'commissioning_assign_crew',
    kind: 'mqtt',
    description: 'Assign a registered Pulse bracelet to a crew member (gw/v1/commissioning/assign_crew).',
    // commissioning_handler.dart:390-400: first names only.
    input: z.object({ mac: z.string(), crew_name: z.string(), crew_id: z.string().optional(), actor: z.string().optional() }),
    build(a) {
      const actor = opt<string>(a, 'actor');
      return json(
        'gw/v1/commissioning/assign_crew',
        om(
          ['mac', s(a, 'mac')],
          ['crew_name', firstNameOnly(s(a, 'crew_name'))],
          ['crew_id', nonEmpty(opt<string>(a, 'crew_id'))],
          ['actor', actor !== undefined && actor.trim().length > 0 ? firstNameOnly(actor) : undefined],
        ),
        0,
      );
    },
  },
  {
    tool: 'commissioning_release_crew',
    kind: 'mqtt',
    description: 'Release the crew assignment of a Pulse bracelet (gw/v1/commissioning/release_crew).',
    // commissioning_handler.dart:458-462.
    input: z.object({ mac: z.string(), actor: z.string().optional() }),
    build(a) {
      const actor = opt<string>(a, 'actor')?.trim();
      return json('gw/v1/commissioning/release_crew', om(['mac', s(a, 'mac')], ['actor', nonEmpty(actor)]), 0);
    },
  },
  {
    tool: 'fleet_config_set',
    kind: 'mqtt',
    fleet: true,
    description: "Push the boat's fleet list (priority, standby) as the owner (gw/v1/config/fleet, retained).",
    // mqtt_device_commands.dart:846-863: {"version","app_push"?,"devices"}, retained, QoS 1.
    // Only the two lists the app's owner paths build are taken (ownerFleetList).
    input: z.object({ devices: z.array(map), app_push: z.boolean().optional() }),
    build(a, c) {
      const why = ownerFleetList(a['devices'] as Record<string, unknown>[], a['app_push'] === true, c.last('gw/v1/config/fleet')?.text ?? null);
      if (why !== null) return { reason: 'bad_args', body: why };
      return json(
        'gw/v1/config/fleet',
        om(
          ['version', c.v.at('version', () => c.fleetVersion)],
          ['app_push', a['app_push'] === true ? true : undefined],
          ['devices', fromJs(a['devices'])],
        ),
        1,
        true,
      );
    },
  },
  {
    tool: 'sync_request_snapshot',
    kind: 'mqtt',
    description: 'Ask the boat for a boat.db snapshot (gw/v1/sync/request_snapshot).',
    // mqtt_service.dart:1305-1311.
    input: z.object({}),
    build: () => ({ topic: 'gw/v1/sync/request_snapshot', payload: '{"from":"app"}', qos: 1, retain: false }),
  },
  {
    tool: 'waypoints_command',
    kind: 'mqtt',
    description: 'Create, update, delete or reorder waypoints (gw/v1/nav/waypoints/cmd).',
    // mqtt_device_commands.dart:612-651.
    input: z.object({ action: z.enum(['create', 'update', 'delete', 'reorder']), waypoint: map.optional(), id: z.string().optional(), ids: z.array(z.string()).optional() }),
    build(a) {
      const act = s(a, 'action');
      const t = 'gw/v1/nav/waypoints/cmd';
      if (act === 'delete') return a['id'] === undefined ? { reason: 'bad_args', body: 'delete needs id' } : json(t, om(['action', act], ['id', s(a, 'id')]));
      if (act === 'reorder') return a['ids'] === undefined ? { reason: 'bad_args', body: 'reorder needs ids' } : json(t, om(['action', act], ['ids', a['ids'] as string[]]));
      return a['waypoint'] === undefined ? { reason: 'bad_args', body: `${act} needs waypoint` } : json(t, om(['action', act], ['waypoint', fromJs(a['waypoint'])]));
    },
  },
  {
    tool: 'routes_command',
    kind: 'mqtt',
    description: 'Create, update, delete or activate routes (gw/v1/nav/routes/cmd); set_active without id deactivates.',
    // mqtt_device_commands.dart:662-701.
    input: z.object({ action: z.enum(['create', 'update', 'delete', 'set_active']), route: map.optional(), id: z.string().optional() }),
    build(a) {
      const act = s(a, 'action');
      const t = 'gw/v1/nav/routes/cmd';
      if (act === 'set_active') return json(t, om(['action', act], ['id', nonEmpty(opt<string>(a, 'id'))]));
      if (act === 'delete') return a['id'] === undefined ? { reason: 'bad_args', body: 'delete needs id' } : json(t, om(['action', act], ['id', s(a, 'id')]));
      return a['route'] === undefined ? { reason: 'bad_args', body: `${act} needs route` } : json(t, om(['action', act], ['route', fromJs(a['route'])]));
    },
  },
  {
    tool: 'zonewalk_control',
    kind: 'mqtt',
    description: 'Zone walk ARM, FLAG (with place_id) or DISARM (gw/v1/zonewalk/walk).',
    // mqtt_service.dart:2252-2256: the message verbatim, QoS 1, not retained.
    input: z.object({ kind: z.enum(['arm', 'flag', 'disarm']), place_id: z.string().optional() }),
    build: (a) => json('gw/v1/zonewalk/walk', om(['kind', s(a, 'kind')], ['place_id', opt<string>(a, 'place_id')])),
  },
  {
    tool: 'sail_inventory_set',
    kind: 'mqtt',
    description: 'Store the sail inventory on the master (gw/v1/command/sail_inventory): {"sails": [...], "presets": [...]}.',
    // polar_handler.dart:185-189.
    input: z.object({ inventory: map }),
    build: (a) => json('gw/v1/command/sail_inventory', fromJs(a['inventory'])),
  },
  {
    tool: 'polar_filter_set',
    kind: 'mqtt',
    description: 'The polar display filter (gw/v1/command/polar_filter).',
    // polar_handler.dart:193-207.
    input: z.object({ mode: z.enum(['true_wind', 'apparent_wind']), motor_filter: z.enum(['sailing_only', 'motor_only', 'all']) }),
    build: (a, c) =>
      json('gw/v1/command/polar_filter', om(['mode', s(a, 'mode')], ['motor_filter', s(a, 'motor_filter')], ['ts', c.v.at('ts', () => c.now())])),
  },
  {
    tool: 'sailing_state_set',
    kind: 'mqtt',
    description:
      'The crew\'s sail choice (sail_config + preset), engine statement (engine_on) or engine mode (engine_mode auto|manual, engine_rpm) — one per call (gw/v1/command/sailing_state).',
    // polar_handler.dart:225 sail choice, :252 engine_on, :269 engine mode.
    input: z.object({
      sail_config: z.number().int().min(1).max(65535).optional(),
      preset: z.string().nullable().optional(),
      engine_on: z.boolean().optional(),
      engine_mode: z.enum(['auto', 'manual']).optional(),
      engine_rpm: z.number().int().optional(),
    }),
    build(a, c) {
      const forms = [a['sail_config'] !== undefined, a['engine_on'] !== undefined, a['engine_mode'] !== undefined].filter(Boolean).length;
      if (forms !== 1) return { reason: 'bad_args', body: 'exactly one of sail_config, engine_on, engine_mode' };
      const ts = (): number => c.v.at('ts', () => c.now());
      const t = 'gw/v1/command/sailing_state';
      if (a['sail_config'] !== undefined) {
        return json(t, om(['sail_config', a['sail_config'] as number], ['preset', (a['preset'] as string | null | undefined) ?? null], ['ts', ts()]));
      }
      if (a['engine_on'] !== undefined) return json(t, om(['engine_on', a['engine_on'] as boolean], ['ts', ts()]));
      const manual = a['engine_mode'] === 'manual';
      return json(
        t,
        om(['engine_mode', manual ? 'manual' : 'auto'], ['engine_rpm', manual ? opt<number>(a, 'engine_rpm') : undefined], ['ts', ts()]),
      );
    },
  },
  {
    tool: 'motion_exposure_override',
    kind: 'mqtt',
    description: 'The stated sea state, or back to auto (gw/v1/command/motion_exposure_override): payload {"mode", "label"?}.',
    // motion_exposure_handler.dart:92-105.
    input: z.object({ payload: map }),
    build: (a) => json('gw/v1/command/motion_exposure_override', fromJs(a['payload'])),
  },
  {
    tool: 'instrument_forget',
    kind: 'mqtt',
    description: 'Ask the master to forget one roster instrument class (gw/v1/command/instrument_forget).',
    // watched_functions_handler.dart:73-89.
    input: z.object({ class: z.string() }),
    build: (a, c) => json('gw/v1/command/instrument_forget', om(['class', s(a, 'class')], ['ts', c.v.at('ts', () => c.now())])),
  },
  {
    tool: 'crew_add',
    kind: 'mqtt',
    description: 'Add or edit one crew member (gw/v1/crew/add); reset_phone clears the phone bound to the entry.',
    // crew_handler.dart:420-430; crew_models.dart:96-147 CrewMember defaults and toJson.
    input: z.object({
      member: z
        .object({
          id: z.string(),
          name: z.string(),
          role: z.enum(CREW_ROLES).optional(),
          bracelet_mac: z.string().optional(),
          cabin: z.string().optional(),
          watch_participation: z.string().optional(),
          watch_modifier_h: z.number().optional(),
          presleep_hours: z.number().optional(),
          account_id: z.string().optional(),
          user_uuid: z.string().optional(),
        })
        .strict(),
      reset_phone: z.boolean().optional(),
    }),
    build(a) {
      const m = a['member'] as Record<string, unknown>;
      return crew(
        'gw/v1/crew/add',
        om([
          'member',
          om(
            ['id', s(m, 'id')],
            ['name', firstNameOnly(s(m, 'name'))],
            ['role', opt<string>(m, 'role') ?? 'crew'],
            ['bracelet_mac', nonEmpty(opt<string>(m, 'bracelet_mac'))],
            ['cabin', opt<string>(m, 'cabin')],
            ['watch_participation', opt<string>(m, 'watch_participation') ?? 'primary'],
            ['watch_modifier_h', dbl(opt<number>(m, 'watch_modifier_h') ?? 0)],
            ['presleep_hours', dbl(opt<number>(m, 'presleep_hours') ?? 8)],
            ['account_id', nonEmpty(opt<string>(m, 'account_id'))],
            ['user_uuid', nonEmpty(opt<string>(m, 'user_uuid'))],
            ['crew_pub', a['reset_phone'] === true ? '' : undefined],
          ),
        ]),
        false,
      );
    },
  },
  {
    tool: 'crew_remove',
    kind: 'mqtt',
    description: 'Remove one crew member (gw/v1/crew/remove).',
    // crew_handler.dart:437-439.
    input: z.object({ id: z.string() }),
    build: (a) => crew('gw/v1/crew/remove', om(['id', s(a, 'id')]), false),
  },
  {
    tool: 'crew_merge',
    kind: 'mqtt',
    description: 'Merge a guest crew entry into an app user (gw/v1/crew/merge).',
    // crew_handler.dart:517-524.
    input: z.object({ guest_id: z.string(), target_id: z.string() }),
    build: (a) => crew('gw/v1/crew/merge', om(['guest_id', s(a, 'guest_id')], ['target_id', s(a, 'target_id')]), false),
  },
  {
    tool: 'watch_schedule_set',
    kind: 'mqtt',
    description: 'Publish the watch schedule (gw/v1/crew/watch_schedule, retained).',
    // crew_handler.dart:461-470.
    input: z.object({ schedule: map }),
    build: (a) => crew('gw/v1/crew/watch_schedule', fromJs(a['schedule']), true),
  },
  {
    tool: 'watch_double_set',
    kind: 'mqtt',
    description: 'Publish the watch doubling overlay; overlay null revokes it (gw/v1/crew/watch_double, retained).',
    // crew_handler.dart:488-491: null → '{}'.
    input: z.object({ overlay: map.nullable() }),
    build(a) {
      const o = a['overlay'];
      return o === null || o === undefined
        ? { topic: 'gw/v1/crew/watch_double', payload: '{}', qos: 1, retain: true }
        : crew('gw/v1/crew/watch_double', fromJs(o), true);
    },
  },
  {
    tool: 'crew_photo_set',
    kind: 'mqtt',
    description: "A crew member's photo thumbnail, base64 (gw/v1/crew/<crew_id>/photo, retained).",
    // crew_handler.dart:528-536.
    input: z.object({ crew_id: level, thumb: z.string() }),
    build: (a, c) => crew(`gw/v1/crew/${s(a, 'crew_id')}/photo`, om(['thumb', s(a, 'thumb')], ['ts', c.v.at('ts', () => c.now())]), true),
  },
  {
    tool: 'crew_acknowledge',
    kind: 'mqtt',
    description: 'Acknowledge the watch for a crew member (gw/v1/crew/<crew_id>/acknowledge).',
    // crew_handler.dart:494-500.
    input: z.object({ crew_id: level }),
    build: (a, c) =>
      crew(`gw/v1/crew/${s(a, 'crew_id')}/acknowledge`, om(['crew_id', s(a, 'crew_id')], ['timestamp', c.v.at('timestamp', () => c.now())]), false),
  },
  {
    tool: 'crew_presence_set',
    kind: 'mqtt',
    description: 'Announce a presence on board (gw/v1/crew/presence/<user_uuid>, retained).',
    // crew_handler.dart:504-514: first name only.
    input: z.object({ user_uuid: level, name: z.string(), email: z.string().optional(), photo_url: z.string().optional() }),
    build: (a, c) =>
      crew(
        `gw/v1/crew/presence/${s(a, 'user_uuid')}`,
        om(
          ['user_uuid', s(a, 'user_uuid')],
          ['name', firstNameOnly(s(a, 'name'))],
          ['email', opt<string>(a, 'email')],
          ['photo_url', opt<string>(a, 'photo_url')],
          ['connected_at', c.v.at('connected_at', () => c.now())],
        ),
        true,
      ),
  },
  {
    tool: 'pulse_proposal_answer',
    kind: 'mqtt',
    description: "Answer a Pulse bracelet proposal: confirm (it's mine) or decline (gw/v1/crew/<crew_id>/pulse_proposal/…).",
    // commissioning_handler.dart:425-441: {v, mac}, QoS 1.
    input: z.object({ crew_id: level, mac: z.string(), answer: z.enum(['confirm', 'decline']) }),
    build: (a) => json(`gw/v1/crew/${s(a, 'crew_id')}/pulse_proposal/${s(a, 'answer')}`, om(['v', 1], ['mac', s(a, 'mac')])),
  },
  {
    tool: 'ota_command',
    kind: 'mqtt',
    description:
      "Install an update on a Voice (action install, optional bundle url) or ask its OTA status (galvanicvoice/<voice>/ota/command). Returns once sent. The Voice answers on galvanicvoice/<voice>/ota/status; a satellite's answer does not reach the relay (firmware mqtt_client.h:852-856).",
    // ota_handler.dart:357-381 install (QoS 1, held), :394-403 status (QoS 0). With no url the app
    // adds the bundle url of the channel the Voice reports in gw/v1 ota/status (:367-372,
    // galvanicvoice#1409); no reported channel, or one that is not a plain name, sends no url.
    input: z.object({ voice: level, action: z.enum(['install', 'status']), url: z.string().optional() }),
    reads: (a) => otaStatusTopics(s(a, 'voice')),
    build(a, c) {
      const t = `galvanicvoice/${s(a, 'voice')}/ota/command`;
      if (a['action'] === 'status') return json(t, om(['action', 'status']), 0);
      const url = opt<string>(a, 'url') ?? channelBundleUrl(reportedChannel(c, s(a, 'voice')));
      return json(t, om(['action', 'install'], ['url', url]));
    },
  },
  // ---- REST, to the master (telemetry_api.dart; body = utf8(jsonEncode(body)), null = no body) ----
  {
    tool: 'rest_phone_zone',
    kind: 'rest',
    description: "Report this computer's civil zone to the Voice (POST /api/v1/time/phone_zone).",
    // telemetry_api.dart:740-744.
    input: z.object({ zone: z.string(), utc_offset_min: z.number().int() }),
    build: (a) => ({
      method: 'POST',
      path: '/api/v1/time/phone_zone',
      query: null,
      body: dartJsonEncode(om(['zone', s(a, 'zone')], ['utc_offset_min', a['utc_offset_min'] as number])),
    }),
  },
  {
    tool: 'maintenance_item_create',
    kind: 'rest',
    description: 'Add a maintenance item (POST /api/v1/maintenance/items).',
    // telemetry_api.dart:686-687.
    input: z.object({ body: map }),
    build: (a) => ({ method: 'POST', path: '/api/v1/maintenance/items', query: null, body: dartJsonEncode(fromJs(a['body'])) }),
  },
  {
    tool: 'maintenance_item_update',
    kind: 'rest',
    description: 'Change a maintenance item: send only the keys being changed (PUT /api/v1/maintenance/items/{id}).',
    // telemetry_api.dart:712-714.
    input: z.object({ id: z.number().int(), body: map }),
    build: (a) => ({ method: 'PUT', path: `/api/v1/maintenance/items/${a['id'] as number}`, query: null, body: dartJsonEncode(fromJs(a['body'])) }),
  },
  {
    tool: 'maintenance_item_delete',
    kind: 'rest',
    description: 'Delete (or retire, when it has history) a maintenance item (DELETE /api/v1/maintenance/items/{id}).',
    // telemetry_api.dart:692-693: body {}.
    input: z.object({ id: z.number().int() }),
    build: (a) => ({ method: 'DELETE', path: `/api/v1/maintenance/items/${a['id'] as number}`, query: null, body: '{}' }),
  },
  {
    tool: 'maintenance_event_create',
    kind: 'rest',
    description: 'Record a completion or a repair; body carries its event_uid (POST /api/v1/maintenance/events).',
    // telemetry_api.dart:700-701.
    input: z.object({ body: map }),
    build: (a) => ({ method: 'POST', path: '/api/v1/maintenance/events', query: null, body: dartJsonEncode(fromJs(a['body'])) }),
  },
  {
    tool: 'maintenance_event_update',
    kind: 'rest',
    description: 'Correct a maintenance entry (PUT /api/v1/maintenance/events/{event_uid}).',
    // telemetry_api.dart:723-725.
    input: z.object({ event_uid: level, body: map }),
    build: (a) => ({ method: 'PUT', path: `/api/v1/maintenance/events/${s(a, 'event_uid')}`, query: null, body: dartJsonEncode(fromJs(a['body'])) }),
  },
  {
    tool: 'maintenance_event_delete',
    kind: 'rest',
    description: 'Withdraw a maintenance entry (DELETE /api/v1/maintenance/events/{event_uid}).',
    // telemetry_api.dart:731-732: body {}.
    input: z.object({ event_uid: level }),
    build: (a) => ({ method: 'DELETE', path: `/api/v1/maintenance/events/${s(a, 'event_uid')}`, query: null, body: '{}' }),
  },
  {
    tool: 'log_note_create',
    kind: 'rest',
    description: 'Add a crew log note (POST /api/v1/log-notes).',
    // telemetry_api.dart:786-809.
    input: z.object({
      author_name: z.string(),
      author_id: z.string(),
      time: z.number().int(),
      message: z.string(),
      lat: z.number().optional(),
      lon: z.number().optional(),
      parent_type: z.enum(['trip', 'anchor', 'harbour']),
      parent_session_id: z.number().int(),
    }),
    build: (a) => ({
      method: 'POST',
      path: '/api/v1/log-notes',
      query: null,
      body: dartJsonEncode(
        om(
          ['author_name', s(a, 'author_name')],
          ['author_id', s(a, 'author_id')],
          ['time', a['time'] as number],
          ['message', s(a, 'message')],
          ['lat', optDbl(a, 'lat')],
          ['lon', optDbl(a, 'lon')],
          ['parent_type', s(a, 'parent_type')],
          ['parent_session_id', a['parent_session_id'] as number],
        ),
      ),
    }),
  },
  {
    tool: 'log_note_update',
    kind: 'rest',
    description: 'Edit a log note (PUT /api/v1/log-notes/{id}).',
    // telemetry_api.dart:813-815.
    input: z.object({ id: z.number().int(), message: z.string() }),
    build: (a) => ({ method: 'PUT', path: `/api/v1/log-notes/${a['id'] as number}`, query: null, body: dartJsonEncode(om(['message', s(a, 'message')])) }),
  },
  {
    tool: 'log_note_delete',
    kind: 'rest',
    description: 'Delete a log note (DELETE /api/v1/log-notes/{id}).',
    // telemetry_api.dart:819-820: no body.
    input: z.object({ id: z.number().int() }),
    build: (a) => ({ method: 'DELETE', path: `/api/v1/log-notes/${a['id'] as number}`, query: null, body: null }),
  },
  {
    tool: 'anchor_session_fuel_set',
    kind: 'rest',
    description: 'Record a fuel stop against a finished stay: litres per tank number, engine hours (PUT /api/v1/anchor-sessions/{id}/fuel).',
    // telemetry_api.dart:761-768.
    input: z.object({
      session_id: z.number().int(),
      tank_litres: z.record(z.string().regex(/^[0-9]+$/), z.number()).optional(),
      engine_hours: z.number().optional(),
    }),
    build(a) {
      const tanks = (a['tank_litres'] as Record<string, number> | undefined) ?? {};
      const body: [string, DartValue | undefined][] = Object.entries(tanks).map(([k, v]) => [`fuel_tank_${k}_l`, dbl(v)]);
      body.push(['engine_hours', optDbl(a, 'engine_hours')]);
      return { method: 'PUT', path: `/api/v1/anchor-sessions/${a['session_id'] as number}/fuel`, query: null, body: dartJsonEncode(om(...body)) };
    },
  },
];

/** Doc 0132 §6.4 entries not built: no app publisher, so no body to transcribe. */
/** The Doc 0132 §6.4 names: every tool, and every voice_command verb. */
export const DOC_6_4_NAMES: readonly string[] = [
  ...[
    'check_update', 'publish_status', 'wifi_scan', 'wifi_list_saved', 'identify', 'set_volume', 'set_boat', 'update_boat',
    'reboot', 'wifi_change', 'wifi_switch', 'wifi_forget', 'wifi_forget_ssid', 'wifi_set_order', 'wifi_ap_mode', 'set_channel',
    'wifi_change_boat', 'wifi_seal_boat_network', 'wifi_ap_password_key', 'wifi_ap_password_change',
  ].map((v) => `voice_command:${v}`),
  'voice_config_set', 'voice_param_set', 'voice_time_set', 'captain_settings_set', 'person_keys_deliver', 'boat_record_deliver',
  'voice_messages_set', 'logs_tail', 'telemetry_history_request', 'anchor_command', 'depth_mode_set', 'crew_reminder',
  'nmea_inventory_get', 'nmea_sources_get', 'alert_acknowledge', 'bracelet_command', 'bracelet_list', 'bracelet_register',
  'bracelet_unregister', 'voice_register', 'voice_unregister', 'commissioning_buzz', 'commissioning_assign_crew',
  'commissioning_release_crew', 'fleet_config_set', 'sync_request_snapshot', 'waypoints_command', 'routes_command',
  'zonewalk_control', 'sail_inventory_set', 'polar_filter_set', 'sailing_state_set', 'motion_exposure_override',
  'instrument_forget', 'crew_add', 'crew_remove', 'crew_merge', 'watch_schedule_set', 'watch_double_set', 'crew_photo_set',
  'crew_acknowledge', 'crew_presence_set', 'pulse_proposal_answer', 'ota_command',
  'rest_phone_zone', 'maintenance_item_create',
  'maintenance_item_update', 'maintenance_item_delete', 'maintenance_event_create', 'maintenance_event_update',
  'maintenance_event_delete', 'log_note_create', 'log_note_update', 'log_note_delete', 'anchor_session_fuel_set',
];

export function row(tool: string): Row | undefined {
  return CATALOGUE.find((r) => r.tool === tool);
}

export { isRefused };
