'use strict'

const fs = require('fs')
const path = require('path')
const { spawn } = require('child_process')

const schema = require('./schema.json')
const pkg = require('./package.json')

module.exports = function (app) {
  let options = normalizeOptions({})
  let timer = null
  let stopped = true
  let scanSuppressed = false
  let consecutiveFailures = 0
  let lastAdapterResetAt = 0
  let adapterResetCount = 0
  let bluetoothRestartCount = 0
  let resetAttemptsSinceSuccess = 0
  let eventsOffset = 0
  // Per-device failure tracking, entirely separate from the adapter-wide
  // counter above. That counter is deliberately global/shared - so a
  // single flaky battery's occasional failure doesn't reset the shared
  // adapter out from under two otherwise-healthy siblings - but that
  // same property means a battery whose GATT session gets permanently
  // wedged while its siblings keep succeeding can never trip it: every
  // sibling success resets consecutiveFailures back to 0 before this
  // one device's own failures could ever accumulate to the threshold.
  // (Observed directly: bat3 failed every ~55s poll for over an hour
  // while bat1/bat2 succeeded every cycle in between - consecutiveFailures
  // never got past 1.) This map tracks each device's own streak
  // independently, keyed by MAC (falling back to id), and escalates
  // through a device-scoped tier before ever touching the shared adapter.
  const deviceFailures = new Map()

  const plugin = {
    id: pkg.name,
    name: 'BLE Coordinator Noomi',
    description: 'Coordinates shared BLE adapter access between multiple BLE-consuming Signal K plugins: enforces exclusive GATT windows, runs a shared adapter-health watchdog, publishes unified BLE status.',
    schema,
    start,
    stop
  }

  function start (rawOptions) {
    options = normalizeOptions(rawOptions)
    stopped = false
    consecutiveFailures = 0
    ensureLockDir()
    if (!acquireInstanceGuard()) {
      setError('BLE coordinator disabled because another coordinator instance is already registered')
      return
    }
    ensureEventsFile()
    eventsOffset = safeFileSize(eventsPath())
    debugLog('coordinator start', {
      lockDir: options.lockDir,
      tickMs: options.tickMs,
      adapterInterface: options.adapterInterface,
      adapterResetAfterFailures: options.adapterResetAfterFailures,
      adapterResetCooldownMs: options.adapterResetCooldownMs,
      bluetoothRestartAfterResets: options.bluetoothRestartAfterResets,
      deviceResetAfterFailures: options.deviceResetAfterFailures,
      deviceResetCooldownMs: options.deviceResetCooldownMs,
      deviceDisconnectTimeoutMs: options.deviceDisconnectTimeoutMs
    })
    setStatus('Coordinator active')
    publishCoordinatorStatus('idle', null)
    schedule(0)
  }

  function stop () {
    debugLog('coordinator stop')
    stopped = true
    if (timer) {
      clearTimeout(timer)
      timer = null
    }
    releaseInstanceGuard()
  }

  function schedule (delay) {
    if (stopped) return
    if (timer) clearTimeout(timer)
    timer = setTimeout(tick, delay)
  }

  async function tick () {
    if (stopped) return
    try {
      await enforceExclusiveWindow()
      await processNewEvents()
    } catch (err) {
      debugLog('tick error', { error: err.message })
    } finally {
      schedule(options.tickMs)
    }
  }

  // A consumer signals "I need exclusive BLE access" by writing
  // request-exclusive.json (protocol unchanged from before this plugin
  // existed - existing consumers need no changes to keep working). The
  // coordinator's job is to make that request actually mean something by
  // proactively suppressing scanning for as long as the file exists,
  // instead of leaving each consumer to do it themselves.
  async function enforceExclusiveWindow () {
    const requested = readJsonFileSafe(requestPath())
    const active = !!requested

    if (active) {
      await runBluetoothctl(['scan', 'off'])
      if (!scanSuppressed) {
        debugLog('exclusive window active, scan suppressed', {
          owner: requested.owner,
          battery: requested.battery,
          address: requested.address
        })
        scanSuppressed = true
        publishCoordinatorStatus('enforcing-exclusive', requested)
      }
    } else if (scanSuppressed) {
      debugLog('exclusive window cleared')
      scanSuppressed = false
      publishCoordinatorStatus('idle', null)
    }
  }

  // Consumers append one JSON line per read attempt outcome to a shared
  // events log instead of each running their own adapter watchdog. This
  // way the "N consecutive failures -> reset hci0" decision reflects the
  // health of the shared adapter as seen across every consumer, not just
  // one plugin's own attempts.
  async function processNewEvents () {
    const filePath = eventsPath()
    const size = safeFileSize(filePath)
    if (size === null) return
    if (size < eventsOffset) {
      debugLog('events file shrank, restarting from top', { size, previousOffset: eventsOffset })
      eventsOffset = 0
    }
    if (size === eventsOffset) return

    const length = size - eventsOffset
    const buffer = Buffer.alloc(length)
    const fd = fs.openSync(filePath, 'r')
    try {
      fs.readSync(fd, buffer, 0, length, eventsOffset)
    } finally {
      fs.closeSync(fd)
    }
    eventsOffset = size

    const lines = buffer.toString('utf8').split('\n').filter(Boolean)
    for (const line of lines) {
      let event
      try {
        event = JSON.parse(line)
      } catch (_) {
        continue
      }
      await handleEvent(event)
    }
  }

  async function handleEvent (event) {
    if (event.event === 'success') {
      if (consecutiveFailures > 0 || resetAttemptsSinceSuccess > 0) {
        debugLog('consecutive failures reset by success event', { consumer: event.consumer })
      }
      consecutiveFailures = 0
      resetAttemptsSinceSuccess = 0
      await handleDeviceEvent(event)
      return
    }
    if (event.event !== 'failure') return

    consecutiveFailures += 1
    debugLog('failure event received', {
      consumer: event.consumer,
      detail: event.detail,
      consecutiveFailures,
      threshold: options.adapterResetAfterFailures
    })

    // Runs on every failure regardless of whether the shared-adapter
    // threshold below is reached - see the deviceFailures comment above
    // for why the two counters have to be independent.
    const deviceActionTaken = await handleDeviceEvent(event)

    if (consecutiveFailures < options.adapterResetAfterFailures) return

    // Both watchdogs read the same event stream, so on a host with only
    // one active device (or one that happens to be the sole source of
    // failures right now), a single failure event can cross both
    // thresholds at once. If the device path already disconnected/reset/
    // restarted for this exact event, running the shared-adapter action
    // too would be a redundant, back-to-back repeat of the same physical
    // operation (or worse, a second hciconfig down/up right on top of
    // the first one's sleeps) - skip it and just clear the counter, same
    // as a real recovery would.
    if (deviceActionTaken) {
      debugLog('shared-adapter threshold also reached, but the device-scoped watchdog already acted on this event - skipping a redundant action', {
        consumer: event.consumer
      })
      consecutiveFailures = 0
      return
    }

    const now = Date.now()
    if (now - lastAdapterResetAt < options.adapterResetCooldownMs) {
      debugLog('adapter reset skipped, still in cooldown', {
        sinceLastResetMs: now - lastAdapterResetAt,
        cooldownMs: options.adapterResetCooldownMs
      })
      return
    }

    lastAdapterResetAt = now
    consecutiveFailures = 0
    resetAttemptsSinceSuccess += 1

    // hci0 down/up (Stufe 2) clears a desynced HCI-UART transport in the
    // common case, but not always: sometimes even the HCI_Reset command
    // hciconfig itself sends times out, because bluetoothd's own state is
    // what is actually wedged, not just the adapter. If plain resets keep
    // not fixing it (no success event arrived between escalations),
    // escalate to a bluetoothd restart (Stufe 3) instead of repeating the
    // same reset that already proved insufficient.
    const escalateToBluetoothRestart = resetAttemptsSinceSuccess > options.bluetoothRestartAfterResets
    if (escalateToBluetoothRestart) {
      await restartBluetoothd(event.consumer)
    } else {
      await resetAdapter(event.consumer)
    }
  }

  // See the deviceFailures comment near the top of this file for why
  // this exists alongside (not instead of) the shared-adapter counter
  // above. Requires the reporting consumer to include `battery` on its
  // events - older consumer versions that don't are simply invisible
  // here and fall through to the shared-adapter path only, same as
  // before this existed.
  async function handleDeviceEvent (event) {
    const battery = event.battery
    if (!battery || (!battery.mac && !battery.id)) return
    const key = battery.mac || battery.id

    let state = deviceFailures.get(key)
    if (!state) {
      state = { count: 0, escalation: 0, lastAttemptAt: 0, name: battery.name || key }
      deviceFailures.set(key, state)
    }
    if (battery.name) state.name = battery.name

    if (event.event === 'success') {
      if (state.count > 0) {
        debugLog('device failure streak reset by success', { device: state.name, mac: key })
      }
      state.count = 0
      state.escalation = 0
      return
    }

    state.count += 1
    debugLog('device failure event', {
      device: state.name,
      mac: key,
      count: state.count,
      threshold: options.deviceResetAfterFailures
    })
    if (state.count < options.deviceResetAfterFailures) return

    const now = Date.now()
    if (now - state.lastAttemptAt < options.deviceResetCooldownMs) {
      debugLog('device recovery skipped, still in cooldown', {
        device: state.name,
        mac: key,
        sinceLastAttemptMs: now - state.lastAttemptAt,
        cooldownMs: options.deviceResetCooldownMs
      })
      return
    }
    state.lastAttemptAt = now
    state.count = 0
    state.escalation += 1

    // Tier 1: disconnect just this device (cheapest, zero blast radius
    // for its siblings). Tier 2+: the disconnect alone didn't help
    // (this same device kept failing after it), so escalate through the
    // existing shared-adapter tiers - reused as-is, just triggered by a
    // device-scoped streak instead of the global one.
    if (state.escalation === 1) {
      await recoverStuckDevice(key, state.name)
    } else if (state.escalation <= options.bluetoothRestartAfterResets) {
      await resetAdapter(`device:${state.name}`)
    } else {
      await restartBluetoothd(`device:${state.name}`)
      state.escalation = 0
    }
  }

  // Directly observed on bat3: BlueZ can end up believing it still holds
  // a GATT connection to a peripheral whose BMS firmware has actually
  // gone silent (`bluetoothctl info <mac>` showed Connected: yes while
  // every read timed out for over an hour). A plain `disconnect` clears
  // that without touching the shared adapter or any other device. If
  // the link is wedged deeply enough that even the disconnect itself
  // doesn't complete, runBluetoothctl's own timeout below still returns
  // (killing the stuck bluetoothctl process) so this can't hang the
  // coordinator's tick loop - the next failure just escalates further.
  async function recoverStuckDevice (mac, name) {
    setStatus(`Disconnecting stuck BLE device ${name} (${mac}) after ${options.deviceResetAfterFailures} consecutive read failures`)
    debugLog('device-scoped disconnect starting', { device: name, mac })
    await runBluetoothctl(['disconnect', mac], options.deviceDisconnectTimeoutMs)
    debugLog('device-scoped disconnect finished', { device: name, mac })
  }

  // hci0 goes fully unpowered during down/up (and bluetoothd itself is
  // briefly unreachable during a restart-bluetooth escalation too). Any
  // consumer that tries to (re)start scanning or connect during that
  // window can crash outright (e.g. bleak's BlueZ backend raises an
  // unhandled BleakBluetoothNotAvailableError from get_default_adapter()
  // if no powered adapter exists) rather than seeing a recoverable error.
  // Hold the same exclusive-window file consumers already watch for the
  // whole operation so nothing attempts BLE activity while the adapter is
  // gone - existing consumers need no changes, they already treat this
  // file's presence as "pause".
  async function resetAdapter (triggeredBy) {
    adapterResetCount += 1
    setStatus(`Resetting BLE adapter (${options.adapterInterface}) after ${options.adapterResetAfterFailures} consecutive failures reported by consumers`)
    debugLog('adapter reset starting', { resetCount: adapterResetCount, resetAttemptsSinceSuccess, triggeredBy, adapterInterface: options.adapterInterface })
    publishAdapterStatus('resetting-adapter')
    const heldOwnRequest = await claimExclusiveForReset()
    try {
      await runSudo(['hciconfig', options.adapterInterface, 'down'])
      await sleep(2000)
      await runSudo(['hciconfig', options.adapterInterface, 'up'])
      await sleep(2000)
    } finally {
      if (heldOwnRequest) releaseExclusiveForReset()
    }
    debugLog('adapter reset finished', { resetCount: adapterResetCount })
    publishAdapterStatus('idle')
  }

  async function restartBluetoothd (triggeredBy) {
    bluetoothRestartCount += 1
    setStatus(`Restarting bluetoothd: ${options.bluetoothRestartAfterResets} adapter reset(s) in a row did not recover BLE`)
    debugLog('bluetoothd restart starting', { bluetoothRestartCount, resetAttemptsSinceSuccess, triggeredBy })
    publishAdapterStatus('restarting-bluetoothd')
    const heldOwnRequest = await claimExclusiveForReset()
    try {
      await runSudo(['systemctl', 'restart', 'bluetooth'], 15000)
      await sleep(3000)
      await runSudo(['hciconfig', options.adapterInterface, 'up'])
      await sleep(2000)
    } finally {
      if (heldOwnRequest) releaseExclusiveForReset()
    }
    debugLog('bluetoothd restart finished', { bluetoothRestartCount })
    publishAdapterStatus('idle')
  }

  // Returns true if this call created the request file (and is therefore
  // responsible for removing it again). If a consumer already holds it,
  // leave it alone - it is already doing the job.
  async function claimExclusiveForReset () {
    if (readJsonFileSafe(requestPath())) {
      debugLog('exclusive window already held by a consumer, reusing it for reset')
      return false
    }
    try {
      fs.writeFileSync(requestPath(), JSON.stringify({
        owner: plugin.id,
        mode: 'exclusive',
        reason: 'adapter-reset',
        timestamp: Date.now()
      }, null, 2) + '\n')
    } catch (err) {
      debugLog('failed to claim exclusive window for reset', { error: err.message })
      return false
    }
    // Give consumers' own ~1s poll loops (e.g. the Victron scanner) a
    // chance to actually notice and stop before pulling the adapter down.
    await sleep(1500)
    return true
  }

  function releaseExclusiveForReset () {
    try {
      const existing = readJsonFileSafe(requestPath())
      if (existing && existing.owner === plugin.id) {
        fs.unlinkSync(requestPath())
      }
    } catch (_) {}
  }

  function ensureLockDir () {
    fs.mkdirSync(options.lockDir, { recursive: true })
  }

  function ensureEventsFile () {
    if (!fs.existsSync(eventsPath())) {
      fs.writeFileSync(eventsPath(), '')
    }
  }

  function requestPath () {
    return path.join(options.lockDir, 'request-exclusive.json')
  }

  function eventsPath () {
    return path.join(options.lockDir, 'events.jsonl')
  }

  function instanceGuardPath () {
    return path.join(options.lockDir, `${plugin.id}-instance.json`)
  }

  function acquireInstanceGuard () {
    try {
      const existing = readJsonFileSafe(instanceGuardPath())
      if (existing && existing.owner === plugin.id && existing.pid && Number(existing.pid) !== process.pid && isPidAlive(existing.pid)) {
        debugLog('live coordinator instance guard found', { pid: existing.pid })
        return false
      }
    } catch (_) {}

    try {
      fs.writeFileSync(instanceGuardPath(), JSON.stringify({
        owner: plugin.id,
        pid: process.pid,
        timestamp: Date.now()
      }, null, 2) + '\n')
      debugLog('instance guard acquired', { pid: process.pid })
      return true
    } catch (err) {
      debugLog('instance guard write failed', { error: err.message })
      return false
    }
  }

  function releaseInstanceGuard () {
    try {
      const existing = readJsonFileSafe(instanceGuardPath())
      if (existing && existing.owner === plugin.id && Number(existing.pid) === process.pid) {
        fs.unlinkSync(instanceGuardPath())
        debugLog('instance guard released', { pid: process.pid })
      }
    } catch (_) {}
  }

  function runBluetoothctl (args, timeoutMs = 5000) {
    return new Promise((resolve) => {
      const child = spawn('bluetoothctl', args, { stdio: 'ignore' })
      let settled = false
      const finish = () => {
        if (settled) return
        settled = true
        clearTimeout(timer)
        resolve()
      }
      const timer = setTimeout(() => {
        try { child.kill('SIGKILL') } catch (_) {}
        finish()
      }, timeoutMs)
      child.on('close', finish)
      child.on('error', (err) => {
        debugLog('bluetoothctl error', { args, error: err.message })
        finish()
      })
    })
  }

  // Generic passwordless-sudo runner, used for both escalation tiers
  // (`hciconfig <if> down/up` and `systemctl restart bluetooth`) instead
  // of a separate wrapper per command.
  function runSudo (args, timeoutMs = 8000) {
    return new Promise((resolve) => {
      const child = spawn('sudo', ['-n', ...args], { stdio: 'ignore' })
      let settled = false
      const finish = () => {
        if (settled) return
        settled = true
        clearTimeout(timer)
        resolve()
      }
      const timer = setTimeout(() => {
        try { child.kill('SIGKILL') } catch (_) {}
        finish()
      }, timeoutMs)
      child.on('close', () => {
        debugLog('sudo command closed', { args })
        finish()
      })
      child.on('error', (err) => {
        debugLog('sudo command spawn error', { args, error: err.message })
        finish()
      })
    })
  }

  function publishCoordinatorStatus (state, request) {
    app.handleMessage(plugin.id, {
      updates: [{
        source: { label: plugin.id },
        timestamp: new Date().toISOString(),
        values: [
          { path: 'noomi.ble.coordinator.state', value: state },
          { path: 'noomi.ble.coordinator.owner', value: request ? request.owner : null },
          { path: 'noomi.ble.coordinator.target', value: request ? request.battery || request.address || null : null }
        ]
      }]
    })
  }

  function publishAdapterStatus (state) {
    app.handleMessage(plugin.id, {
      updates: [{
        source: { label: plugin.id },
        timestamp: new Date().toISOString(),
        values: [
          { path: 'noomi.ble.adapter.state', value: state },
          { path: 'noomi.ble.adapter.resetCount', value: adapterResetCount },
          { path: 'noomi.ble.adapter.bluetoothRestartCount', value: bluetoothRestartCount },
          { path: 'noomi.ble.adapter.lastResetAt', value: lastAdapterResetAt ? new Date(lastAdapterResetAt).toISOString() : null }
        ]
      }]
    })
  }

  function normalizeOptions (raw) {
    const configured = raw || {}
    return {
      lockDir: String(configured.lockDir || '/tmp/signalk-ble'),
      tickMs: clamp(configured.tickMs, 250, 10000, 1000),
      adapterInterface: String(configured.adapterInterface || 'hci0'),
      adapterResetAfterFailures: Math.round(clamp(configured.adapterResetAfterFailures, 2, 10, 3)),
      adapterResetCooldownMs: clamp(configured.adapterResetCooldownMs, 10000, 600000, 60000),
      bluetoothRestartAfterResets: Math.round(clamp(configured.bluetoothRestartAfterResets, 1, 10, 2)),
      deviceResetAfterFailures: Math.round(clamp(configured.deviceResetAfterFailures, 2, 10, 3)),
      deviceResetCooldownMs: clamp(configured.deviceResetCooldownMs, 10000, 600000, 120000),
      deviceDisconnectTimeoutMs: clamp(configured.deviceDisconnectTimeoutMs, 2000, 20000, 6000)
    }
  }

  function setStatus (message) {
    if (typeof app.setPluginStatus === 'function') app.setPluginStatus(message)
    if (typeof app.debug === 'function') app.debug(message)
  }

  function setError (message) {
    if (typeof app.setPluginError === 'function') app.setPluginError(message)
    if (typeof app.error === 'function') app.error(message)
  }

  // See signalk-ble-lifepo4-monitor-noomi's debugLog for the rationale:
  // app.debug() already has its own per-plugin enable switch (Admin UI
  // Server Log page / DEBUG env var) - no local flag needed on top of it.
  function debugLog (message, details) {
    if (!app.debug.enabled) return
    const normalized = pruneUndefined(details)
    const suffix = normalized && Object.keys(normalized).length ? ` ${JSON.stringify(normalized)}` : ''
    app.debug(`${message}${suffix}`)
  }

  return plugin
}

function clamp (value, min, max, fallback) {
  const number = Number(value)
  if (!Number.isFinite(number)) return fallback
  return Math.min(max, Math.max(min, number))
}

function sleep (ms) {
  return new Promise(resolve => setTimeout(resolve, ms))
}

function safeFileSize (filePath) {
  try {
    return fs.statSync(filePath).size
  } catch (_) {
    return null
  }
}

function readJsonFileSafe (filePath) {
  try {
    return JSON.parse(fs.readFileSync(filePath, 'utf8'))
  } catch (_) {
    return null
  }
}

function isPidAlive (pid) {
  const normalized = Number(pid)
  if (!Number.isInteger(normalized) || normalized <= 0) return false
  try {
    process.kill(normalized, 0)
    return true
  } catch (_) {
    return false
  }
}

function pruneUndefined (value) {
  if (!value || typeof value !== 'object') return value
  return Object.fromEntries(Object.entries(value).filter(([, entry]) => entry !== undefined))
}
