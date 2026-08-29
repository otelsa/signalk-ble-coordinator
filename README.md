# signalk-ble-coordinator

Coordinates shared BLE adapter access between multiple Signal K plugins on
a single host with one onboard BLE adapter (`hci0`). Developed on and
running on `noomi-lookout`, the boat "Noomi"'s navigation Raspberry Pi -
references to "Noomi" below describe that origin, the plugin itself is not
boat-specific.

## Why this exists

Two problems showed up in practice when `signalk-victron-ble-noomi` (passive
BLE scanning) and `signalk-ble-lifepo4-monitor-noomi` (active GATT
connections) ran on the same adapter:

1. Active scanning and an active GATT connect attempt can starve each other
   on the same physical radio.
2. Under sustained load, the onboard UART-connected BLE chip on a Raspberry
   Pi can desync at the kernel HCI transport level (`Frame reassembly
   failed`, `command tx timeout`) - independent of which BLE library made
   the connection. Recovering from that needs an adapter reset
   (`hciconfig hci0 down` / `up`), not just retrying at the application
   layer.

Both problems were originally solved inside `signalk-ble-lifepo4-monitor-noomi`
itself (a lock-file protocol plus a local failure-counting watchdog). This
plugin pulls that coordination out into its own component so:

- the logic exists once instead of being duplicated into every future
  BLE-consuming plugin,
- the adapter watchdog reacts to failures from *any* consumer, not just one
  plugin's own attempts,
- each consumer plugin still works standalone if this coordinator is not
  installed - nothing here is a hard dependency.

The idea of a dedicated coordinator for shared BLE adapter access was
confirmed - independently, not copied from - by Signal K's own open
["RFC: Signal K v2 BLE Provider API"](https://github.com/SignalK/signalk-server/issues/2411)
(issue #2411, reference implementation in PR #2588), which describes the exact
same class of problem at server-core scope ("bt-sensors-plugin-sk,
signalk-victron-ble, shelly plugins all fight for the same hci0"). Only the
*concept* was taken from there (exclusive claims for GATT access, a merged
stream for advertisements) - not the code or tech stack. That RFC targets a
much larger scenario (remote gateways, MQTT bridges, a full v2 REST/WS API,
`node-ble`/TypeScript in the server core) than a single Pi with two local BLE
plugins needs; this plugin stays deliberately small and file-protocol-based so
it works across the existing Node (this plugin, the LiFePO4 monitor) and
Python (the Victron fork) processes without a new dependency.

## Protocol

Shared directory: `lockDir` (default `/tmp/signalk-ble`, tmpfs - coordination
state only, not meant to survive a reboot).

| File | Written by | Read by | Purpose |
|---|---|---|---|
| `request-exclusive.json` | A consumer (e.g. the LiFePO4 monitor) | This coordinator, other consumers | "I need exclusive BLE access right now." Unchanged from the original protocol - existing consumers need no changes to keep working. |
| `events.jsonl` | Consumers, append-only | This coordinator | One JSON line per read attempt outcome: `{"consumer": "...", "event": "success"|"failure", "detail": "...", "battery": {"id": "...", "mac": "...", "name": "..."} \| null, "timestamp": 169...}`. Feeds both watchdogs below. `battery` is optional - a consumer that doesn't send it still gets the shared-adapter watchdog, just not per-device recovery. |
| `<plugin-name>-instance.json` (e.g. `signalk-ble-coordinator-instance.json`, or `signalk-ble-coordinator-noomi-instance.json` for a locally-renamed install) | This coordinator | Consumers (to detect whether a coordinator is running), this coordinator (single-instance guard) | Presence + live PID marks whether a coordinator instance is currently active. |

Two independent watchdogs read the same `events.jsonl` stream:

**Shared-adapter watchdog** (unchanged from earlier versions):

- While `request-exclusive.json` exists, the coordinator repeatedly issues
  `bluetoothctl scan off` so the exclusive window is actually enforced, not
  just requested.
- The coordinator tails `events.jsonl`. A `"success"` event resets the
  failure streak; `"failure"` increments it. After
  `adapterResetAfterFailures` consecutive failures (from any consumer, in
  any combination), it runs `sudo -n hciconfig <adapterInterface> down` /
  `up` (with `adapterResetCooldownMs` as a minimum gap between resets, so a
  reset that doesn't help can't itself become a source of thrashing).
- A single adapter reset does not always clear a wedged HCI-UART
  transport - sometimes even the `HCI_Reset` command `hciconfig up` itself
  sends times out, because `bluetoothd`'s own state is what's actually
  stuck, not just the adapter. If `bluetoothRestartAfterResets` consecutive
  adapter resets happen with no intervening success, the coordinator
  escalates to `sudo -n systemctl restart bluetooth` followed by
  `hciconfig <adapterInterface> up` instead of repeating a reset that has
  already proven insufficient. Any real success resets this counter too.

**Per-device watchdog** (since 0.3.0): the shared-adapter counter above is
deliberately global, so one flaky device's occasional failure can't reset
the adapter out from under otherwise-healthy siblings - but that same
property means a device whose BLE connection gets *permanently* wedged
while its siblings keep succeeding can never trip it: every sibling
success resets the shared counter back to 0 before that one device's own
failures could accumulate to the threshold. Observed directly on Noomi: a
BMS stayed stuck on `Connected: yes` at the BlueZ level (silently failing
every read) for over an hour while two sibling batteries on the same
adapter succeeded every cycle in between - the shared counter never got
past 1.

The per-device watchdog tracks each `battery.mac` (or `battery.id` if no
`mac`) independently. After `deviceResetAfterFailures` consecutive
failures for the *same* device (with `deviceResetCooldownMs` as the
minimum gap between attempts for that device):

1. **First attempt**: `bluetoothctl disconnect <mac>` targeting only that
   device - clears a stuck GATT session without touching the shared
   adapter or any other device at all.
2. **Still failing after that**: escalate through the same
   `resetAdapter` / `restartBluetoothd` tiers the shared watchdog uses,
   just triggered by this one device's own streak instead of the global
   one.

Status is published to `noomi.ble.coordinator.*` and `noomi.ble.adapter.*`
(`state`, `resetCount`, `bluetoothRestartCount`, `lastResetAt`) - under the
plugin's own vessel branch, not the reserved `resources` namespace, which
Signal K limits to routes/waypoints/notes/regions/charts registered
through `resourcesApi`.

## Debug logging

This plugin has no debug config option of its own - it uses Signal K's own per-plugin debug
channel (`app.debug()`). Enable it by adding this plugin's installed package name (`signalk-ble-coordinator`,
or e.g. `signalk-ble-coordinator-noomi` for a locally-renamed install) to
`~/.signalk/debug` (comma-separated if combined with other plugins) and restarting Signal K,
or toggling it on for this plugin in the Admin UI's Server Log page.

## Requirements

- Passwordless `sudo` for `hciconfig` **and** `systemctl restart bluetooth`
  for the user running Signal K (both verified to work non-interactively
  from a spawned child process, not just an interactive shell).
- Only one coordinator instance should run against a given `lockDir` at a
  time; a second instance disables itself and reports an error rather than
  fighting the first one.

## Not a dependency

Consumer plugins should keep working if this coordinator is not installed:
`signalk-victron-ble-noomi` already only checks whether
`request-exclusive.json` exists, and `signalk-ble-lifepo4-monitor-noomi`
falls back to its own local adapter watchdog when it does not detect a live
coordinator instance. Install this plugin when running more than one
BLE-consuming plugin on the same adapter; a single BLE plugin alone has
nothing to coordinate with and does not need it.
