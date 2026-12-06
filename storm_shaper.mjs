/**
 * Zigbee2MQTT External Extension: StormShaper
 *
 * Coalesces bursts of per-light MQTT ON/OFF commands into a single Z2M Groupcast
 * (`disableDefaultResponse: true`), followed by a staggered post-Groupcast
 * `genOnOff.onOff` verification sweep with bounded corrective unicasts and
 * instant supersede/cancellation on newer user commands.
 *
 * Zero external dependencies. Compatible with Node.js >= 20 and Zigbee2MQTT 2.x.
 */

export const DEFAULT_CONFIG = Object.freeze({
    coalesceWindowMs: 100,
    minCoalesceCount: 2,
    verifyDelayMs: 350,
    staggerMs: 40,
    retryDelayMs: 150,
    maxRetries: 2,
    maxConcurrentVerifications: 2,
    maxConcurrentUnicasts: 2,
    interGroupcastDelayMs: 150,
    earlyFlushOnFullGroup: false,
    requireFullGroupMatch: true,
    groupCacheTtlMs: 300000,
    maxGroupcastVerifications: 64,
    rpcTimeoutMs: 4000,
    offlineTimeoutThreshold: 2,
    offlineCooldownMs: 30000,
    stateDedupTtlMs: 1500,
});

const NOOP_LOGGER = Object.freeze({
    debug() {},
    info() {},
    warn() {},
    error() {},
});

const SET_SUBTOPIC_RE = /^(.+?)\/set\/([^/]+)$/;

/**
 * Normalize an ON/OFF state value to `'ON' | 'OFF' | null`.
 * @param {unknown} value
 * @returns {'ON' | 'OFF' | null}
 */
export function normalizeState(value) {
    if (typeof value === 'boolean') return value ? 'ON' : 'OFF';
    if (typeof value === 'number') return value === 0 ? 'OFF' : 'ON';
    if (typeof value === 'string') {
        const upper = value.trim().toUpperCase();
        if (upper === 'ON' || upper === '1' || upper === 'TRUE') return 'ON';
        if (upper === 'OFF' || upper === '0' || upper === 'FALSE') return 'OFF';
    }
    return null;
}

/**
 * Pure, deterministic StormShaper policy engine.
 *
 * Designed for direct unit testing with fake timers and clean separation from
 * Zigbee2MQTT runtime objects.
 */
export class StormShaperCore {
    /**
     * @param {object} transport
     * @param {(groupId: string, targetState: 'ON' | 'OFF', memberIds?: string[]) => Promise<void>} transport.sendGroupcast
     * @param {(deviceId: string, targetState: 'ON' | 'OFF') => Promise<void>} transport.sendUnicast
     * @param {(deviceId: string) => Promise<'ON' | 'OFF' | null>} transport.readState
     * @param {(groupId: string) => string[] | undefined} [transport.getGroupMembers]
     * @param {(deviceId: string, targetState: 'ON' | 'OFF') => Promise<void> | void} [transport.onHealed]
     * @param {Partial<typeof DEFAULT_CONFIG>} [config]
     * @param {{ setTimeout: typeof setTimeout, clearTimeout: typeof clearTimeout }} [timers]
     * @param {{ debug?: Function, info?: Function, warn?: Function, error?: Function }} [logger]
     */
    constructor(transport, config = {}, timers = globalThis, logger = NOOP_LOGGER) {
        if (!transport || typeof transport.sendGroupcast !== 'function' ||
            typeof transport.sendUnicast !== 'function' ||
            typeof transport.readState !== 'function') {
            throw new TypeError('StormShaperCore requires transport.{sendGroupcast, sendUnicast, readState}');
        }

        this.transport = transport;
        this.config = Object.freeze({ ...DEFAULT_CONFIG, ...config });
        this.timers = {
            setTimeout: timers.setTimeout.bind(timers),
            clearTimeout: timers.clearTimeout.bind(timers),
        };
        this._now =
            typeof timers?.now === 'function'
                ? () => timers.now()
                : typeof timers?.now === 'number'
                    ? () => timers.now
                    : () => Date.now();
        this.logger = {
            debug: typeof logger?.debug === 'function' ? logger.debug.bind(logger) : NOOP_LOGGER.debug,
            info: typeof logger?.info === 'function' ? logger.info.bind(logger) : NOOP_LOGGER.info,
            warn: typeof logger?.warn === 'function' ? logger.warn.bind(logger) : NOOP_LOGGER.warn,
            error: typeof logger?.error === 'function' ? logger.error.bind(logger) : NOOP_LOGGER.error,
        };

        /** @type {Map<string, number>} */
        this._epochs = new Map();
        this._epochSeq = 0;
        /** @type {Map<string, number>} */
        this._activeAsync = new Map();
        /** @type {Map<string, { deviceId: string, targetState: 'ON' | 'OFF', groupIds: string[], epoch: number }>} */
        this._pendingBatch = new Map();
        /** @type {ReturnType<typeof setTimeout> | null} */
        this._coalesceTimer = null;
        /** @type {Map<string, { timer: ReturnType<typeof setTimeout>, targetState: 'ON' | 'OFF', epoch: number, attempt: number }>} */
        this._deviceTimers = new Map();
        /** @type {Map<string, { deviceId: string, targetState: 'ON' | 'OFF', epoch: number, attempt: number }>} */
        this._verifyQueue = new Map();
        this._activeVerifications = 0;
        /** @type {Map<string, { deviceId: string, targetState: 'ON' | 'OFF', groupIds: string[], epoch: number }>} */
        this._unicastQueue = new Map();
        this._activeUnicasts = 0;
        /** @type {Set<{ timer: ReturnType<typeof setTimeout>, resolve: () => void }>} */
        this._delayTimers = new Set();
        /** @type {Set<{ timer: ReturnType<typeof setTimeout> | null, reject: (err: Error) => void }>} */
        this._rpcTimers = new Set();
        /** @type {Map<string, { targetState: 'ON' | 'OFF', epoch: number, confirmed: boolean }>} */
        this._inflightGroupcast = new Map();
        /** @type {Map<string, { consecutiveTimeouts: number, openUntil: number }>} */
        this._offlineBreakers = new Map();
        this._flushing = false;
        this._stopped = false;

        this._stats = {
            enqueued: 0,
            groupcastsSent: 0,
            unicastsSent: 0,
            correctiveUnicastsSent: 0,
            verificationsScheduled: 0,
            verificationsRun: 0,
            verificationsCancelled: 0,
            verificationsCapped: 0,
            passiveConfirmations: 0,
            healed: 0,
            exhausted: 0,
            superseded: 0,
            rpcTimeouts: 0,
            circuitBreakerTrips: 0,
            cooldownSkipped: 0,
            stateDeduplicated: 0,
        };
    }

    /**
     * Enqueue a binary ON/OFF light command into the coalesce window.
     * Any pending verification or retry for this device is immediately cancelled.
     *
     * @param {string} deviceId
     * @param {'ON' | 'OFF' | boolean | number | string} rawState
     * @param {string[]} [groupIds]
     * @param {{ alreadyInState?: boolean }} [options]
     * @returns {boolean} true if enqueued, false if ignored (stopped or invalid state)
     */
    enqueue(deviceId, rawState, groupIds = [], options = {}) {
        if (this._stopped) return false;
        const targetState = normalizeState(rawState);
        if (!targetState) return false;

        const hadActivity =
            this._pendingBatch.has(deviceId) ||
            this._deviceTimers.has(deviceId) ||
            this._hasQueuedVerification(deviceId);
        const epoch = this._bumpEpoch(deviceId);
        this._inflightGroupcast.delete(deviceId);
        this._cancelDeviceTimer(deviceId, true);
        this._removeQueuedUnicast(deviceId);
        if (hadActivity) {
            this._stats.superseded += 1;
        }

        const uniqueGroups = Array.isArray(groupIds) ? [...new Set(groupIds.filter(Boolean))] : [];
        const entry = {
            deviceId,
            targetState,
            groupIds: uniqueGroups,
            epoch,
            alreadyInState: Boolean(options?.alreadyInState),
        };
        this._pendingBatch.set(deviceId, entry);
        this._stats.enqueued += 1;

        if (this._shouldEarlyFlush(entry)) {
            if (this._coalesceTimer !== null) {
                this.timers.clearTimeout(this._coalesceTimer);
                this._coalesceTimer = null;
            }
            this._coalesceTimer = this.timers.setTimeout(() => {
                this._coalesceTimer = null;
                void this._flushBatch();
            }, 0);
        } else if (this._coalesceTimer === null) {
            this._coalesceTimer = this.timers.setTimeout(() => {
                this._coalesceTimer = null;
                void this._flushBatch();
            }, this.config.coalesceWindowMs);
        }

        return true;
    }

    /**
     * Confirm a device's actual observed state (e.g., from a passive Zigbee
     * `attributeReport` or `readResponse` on `genOnOff`).
     *
     * If a pending post-Groupcast verification matches `actualState`, cancels
     * the scheduled `readState` poll to eliminate redundant Zigbee airtime.
     *
     * @param {string} deviceId
     * @param {'ON' | 'OFF' | boolean | number | string} rawActualState
     * @returns {boolean} true if a pending verification was confirmed & cancelled
     */
    confirmState(deviceId, rawActualState) {
        if (this._stopped || !deviceId) return false;
        const actualState = normalizeState(rawActualState);
        if (!actualState) return false;

        // Any live passive report proves the device is responsive on the radio.
        this._recordRpcSuccess(deviceId);

        let pending = this._deviceTimers.get(deviceId) ?? null;
        let fromQueue = false;
        if (!pending) {
            pending = this._verifyQueue.get(deviceId) ?? null;
            if (pending) {
                fromQueue = true;
            }
        }
        if (!pending) {
            const inflight = this._inflightGroupcast.get(deviceId);
            if (
                inflight &&
                !inflight.confirmed &&
                this._getEpoch(deviceId) === inflight.epoch &&
                inflight.targetState === actualState
            ) {
                inflight.confirmed = true;
                this._stats.passiveConfirmations += 1;
                return true;
            }
            return false;
        }
        if (this._getEpoch(deviceId) !== pending.epoch) return false;
        if (pending.targetState !== actualState) return false;

        if (fromQueue) {
            this._verifyQueue.delete(deviceId);
            this._stats.verificationsCancelled += 1;
        } else {
            this._cancelDeviceTimer(deviceId, true);
        }

        this._stats.passiveConfirmations += 1;
        if (pending.attempt > 0) {
            this._stats.healed += 1;
            if (typeof this.transport.onHealed === 'function') {
                this._acquireAsync(deviceId);
                Promise.resolve(this.transport.onHealed(deviceId, actualState))
                    .catch((err) => {
                        this.logger.warn(
                            `StormShaper: onHealed hook for "${deviceId}" failed: ${err?.message ?? err}`,
                        );
                    })
                    .finally(() => {
                        this._releaseAsync(deviceId);
                    });
            }
        }
        this._maybeCleanupEpoch(deviceId);
        return true;
    }

    /**
     * Supersede any pending coalesce entry, verification sweep, or retry for a device
     * (e.g., when a user drags a brightness slider or sends a non-binary command).
     *
     * @param {string} deviceId
     */
    supersede(deviceId) {
        const hadPending = this._pendingBatch.delete(deviceId);
        this._inflightGroupcast.delete(deviceId);
        const hadTimer = this._cancelDeviceTimer(deviceId, true);
        this._removeQueuedUnicast(deviceId);
        if (this._epochs.has(deviceId)) {
            this._bumpEpoch(deviceId);
            this._maybeCleanupEpoch(deviceId);
        }

        if (hadPending || hadTimer) {
            this._stats.superseded += 1;
        }

        if (this._pendingBatch.size === 0 && this._coalesceTimer !== null) {
            this.timers.clearTimeout(this._coalesceTimer);
            this._coalesceTimer = null;
        }
    }

    /**
     * Allow the engine to accept commands (e.g. after a previous stop()).
     */
    start() {
        this._stopped = false;
    }

    /**
     * Stop the engine and cancel all pending timers cleanly.
     */
    stop() {
        this._stopped = true;
        if (this._coalesceTimer !== null) {
            this.timers.clearTimeout(this._coalesceTimer);
            this._coalesceTimer = null;
        }
        this._pendingBatch.clear();
        for (const [, meta] of this._deviceTimers) {
            this.timers.clearTimeout(meta.timer);
        }
        this._deviceTimers.clear();
        this._verifyQueue.clear();
        this._unicastQueue.clear();
        for (const entry of this._delayTimers) {
            this.timers.clearTimeout(entry.timer);
            entry.resolve();
        }
        this._delayTimers.clear();
        for (const entry of this._rpcTimers) {
            if (entry.timer !== null) {
                this.timers.clearTimeout(entry.timer);
                entry.timer = null;
            }
        }
        this._rpcTimers.clear();
        this._inflightGroupcast.clear();
        this._offlineBreakers.clear();
        this._epochs.clear();
    }

    /**
     * Snapshot of runtime telemetry counters.
     */
    getStats() {
        return { ...this._stats };
    }

    /**
     * Number of devices with active verification or retry timers (including queued).
     */
    getPendingVerificationCount() {
        return this._deviceTimers.size + this._verifyQueue.size;
    }

    _getEpoch(deviceId) {
        return this._epochs.get(deviceId) ?? 0;
    }

    _bumpEpoch(deviceId) {
        const next = ++this._epochSeq;
        this._epochs.set(deviceId, next);
        return next;
    }

    _acquireAsync(deviceId) {
        this._activeAsync.set(deviceId, (this._activeAsync.get(deviceId) ?? 0) + 1);
    }

    _releaseAsync(deviceId) {
        const next = (this._activeAsync.get(deviceId) ?? 0) - 1;
        if (next <= 0) {
            this._activeAsync.delete(deviceId);
        } else {
            this._activeAsync.set(deviceId, next);
        }
        this._maybeCleanupEpoch(deviceId);
    }

    _hasQueuedVerification(deviceId) {
        return this._verifyQueue.has(deviceId);
    }

    _removeQueuedVerification(deviceId) {
        return this._verifyQueue.delete(deviceId);
    }

    _hasQueuedUnicast(deviceId) {
        return this._unicastQueue.has(deviceId);
    }

    _removeQueuedUnicast(deviceId) {
        return this._unicastQueue.delete(deviceId);
    }

    _shouldEarlyFlush(entry) {
        if (!this.config.earlyFlushOnFullGroup || this._flushing) return false;
        if (typeof this.transport.getGroupMembers !== 'function') return false;
        for (const groupId of entry.groupIds) {
            const members = this.transport.getGroupMembers(groupId);
            if (!Array.isArray(members) || members.length < this.config.minCoalesceCount) continue;
            let allMatch = true;
            for (const id of members) {
                const pending = this._pendingBatch.get(id);
                if (!pending || pending.targetState !== entry.targetState) {
                    allMatch = false;
                    break;
                }
            }
            if (allMatch) return true;
        }
        return false;
    }

    _sleep(ms) {
        if (!(ms > 0) || this._stopped) return Promise.resolve();
        return new Promise((resolve) => {
            const entry = { timer: null, resolve };
            entry.timer = this.timers.setTimeout(() => {
                this._delayTimers.delete(entry);
                resolve();
            }, ms);
            this._delayTimers.add(entry);
        });
    }

    _withRpcTimeout(promise, label) {
        const timeoutMs = this.config.rpcTimeoutMs;
        if (!(timeoutMs > 0)) return promise;
        /** @type {{ timer: ReturnType<typeof setTimeout> | null, reject: (err: Error) => void } | null} */
        let entry = null;
        const clearTimer = () => {
            if (entry && entry.timer !== null) {
                this.timers.clearTimeout(entry.timer);
                entry.timer = null;
                this._rpcTimers.delete(entry);
            }
        };
        const timeoutPromise = new Promise((_, reject) => {
            entry = { timer: null, reject };
            entry.timer = this.timers.setTimeout(() => {
                this._rpcTimers.delete(entry);
                entry.timer = null;
                const err = new Error(`StormShaper: RPC timeout after ${timeoutMs}ms (${label})`);
                err.code = 'RPC_TIMEOUT';
                reject(err);
            }, timeoutMs);
            this._rpcTimers.add(entry);
        });
        const guarded = Promise.resolve(promise).then(
            (val) => {
                clearTimer();
                return val;
            },
            (err) => {
                clearTimer();
                throw err;
            },
        );
        guarded.catch(() => {});
        return Promise.race([guarded, timeoutPromise]);
    }

    _isInOfflineCooldown(deviceId) {
        if (!(this.config.offlineCooldownMs > 0)) return false;
        const rec = this._offlineBreakers.get(deviceId);
        if (!rec) return false;
        if (rec.openUntil > this._now()) return true;
        if (rec.openUntil > 0) {
            rec.openUntil = 0;
        }
        return false;
    }

    _recordRpcSuccess(deviceId) {
        this._offlineBreakers.delete(deviceId);
    }

    _recordRpcTimeout(deviceId) {
        this._stats.rpcTimeouts += 1;
        if (!(this.config.offlineCooldownMs > 0)) return;
        const threshold = Math.max(1, Number(this.config.offlineTimeoutThreshold) || 2);
        let rec = this._offlineBreakers.get(deviceId);
        if (!rec) {
            rec = { consecutiveTimeouts: 0, openUntil: 0 };
            this._offlineBreakers.set(deviceId, rec);
        }
        rec.consecutiveTimeouts += 1;
        if (rec.consecutiveTimeouts >= threshold) {
            rec.openUntil = this._now() + this.config.offlineCooldownMs;
            this._stats.circuitBreakerTrips += 1;
            this.logger.warn(
                `StormShaper: "${deviceId}" hit ${rec.consecutiveTimeouts} consecutive RPC timeouts; entering ${this.config.offlineCooldownMs}ms offline cooldown`,
            );
        }
    }

    _maybeCleanupEpoch(deviceId) {
        if (
            !this._pendingBatch.has(deviceId) &&
            !this._deviceTimers.has(deviceId) &&
            !this._inflightGroupcast.has(deviceId) &&
            !this._hasQueuedVerification(deviceId) &&
            !this._hasQueuedUnicast(deviceId) &&
            (this._activeAsync.get(deviceId) ?? 0) === 0
        ) {
            this._epochs.delete(deviceId);
        }
    }

    _cancelDeviceTimer(deviceId, countAsCancelled) {
        const meta = this._deviceTimers.get(deviceId);
        let cancelled = false;
        if (meta !== undefined) {
            this.timers.clearTimeout(meta.timer);
            this._deviceTimers.delete(deviceId);
            cancelled = true;
        }
        if (this._removeQueuedVerification(deviceId)) {
            cancelled = true;
        }
        if (cancelled && countAsCancelled) {
            this._stats.verificationsCancelled += 1;
        }
        return cancelled;
    }

    async _flushBatch() {
        if (this._stopped || this._flushing || this._pendingBatch.size === 0) return;
        this._flushing = true;

        const snapshot = [...this._pendingBatch.values()];
        this._pendingBatch.clear();

        for (const entry of snapshot) {
            this._acquireAsync(entry.deviceId);
        }

        try {
            let groupcastsDispatchedInBatch = 0;
            /** @type {Record<'ON' | 'OFF', typeof snapshot>} */
            const byPolarity = { ON: [], OFF: [] };
            for (const entry of snapshot) {
                if (this._getEpoch(entry.deviceId) === entry.epoch) {
                    byPolarity[entry.targetState].push(entry);
                }
            }

            for (const targetState of /** @type {const} */ (['ON', 'OFF'])) {
                if (this._stopped) return;
                const entries = [];
                const supersededEntries = [];
                for (const entry of byPolarity[targetState]) {
                    if (this._getEpoch(entry.deviceId) === entry.epoch) {
                        entries.push(entry);
                    } else {
                        supersededEntries.push(entry);
                    }
                }
                if (entries.length === 0) continue;

                const oppositeState = targetState === 'ON' ? 'OFF' : 'ON';
                const conflictingEntries = [...byPolarity[oppositeState], ...supersededEntries];
                /** @type {Set<string> | null} */
                let excludedGroups = null;
                if (conflictingEntries.length > 0) {
                    excludedGroups = new Set();
                    const conflictingIds = new Set();
                    for (const conflict of conflictingEntries) {
                        conflictingIds.add(conflict.deviceId);
                        for (const g of conflict.groupIds) {
                            excludedGroups.add(g);
                        }
                    }
                    if (typeof this.transport.getGroupMembers === 'function') {
                        const candidateGroups = new Set();
                        for (const entry of entries) {
                            for (const g of entry.groupIds) {
                                if (!excludedGroups.has(g)) {
                                    candidateGroups.add(g);
                                }
                            }
                        }
                        for (const g of candidateGroups) {
                            const members = this.transport.getGroupMembers(g);
                            if (Array.isArray(members) && members.some((id) => conflictingIds.has(id))) {
                                excludedGroups.add(g);
                            }
                        }
                    }
                }

                const { selectedGroups, uncovered, knownMembersByGroup } = this._planGroupcasts(
                    entries,
                    excludedGroups,
                );

                for (const { groupId, members } of selectedGroups) {
                    if (this._stopped) return;
                    const activeMembers = members.filter(
                        (entry) => this._getEpoch(entry.deviceId) === entry.epoch,
                    );
                    if (activeMembers.length === 0) continue;
                    if (activeMembers.length < members.length) {
                        uncovered.push(...activeMembers);
                        continue;
                    }
                    const supersededInPass = byPolarity[targetState].filter(
                        (entry) => this._getEpoch(entry.deviceId) !== entry.epoch,
                    );
                    if (supersededInPass.length > 0 || this._pendingBatch.size > 0) {
                        const groupMembers = knownMembersByGroup.get(groupId) ?? null;
                        const hasSupersededInGroup = supersededInPass.some(
                            (entry) =>
                                entry.groupIds.includes(groupId) ||
                                (groupMembers !== null && groupMembers.has(entry.deviceId)),
                        );
                        if (hasSupersededInGroup) {
                            uncovered.push(...activeMembers);
                            continue;
                        }
                        let hasOppositePendingInGroup = false;
                        for (const pending of this._pendingBatch.values()) {
                            if (
                                pending.targetState !== targetState &&
                                (pending.groupIds.includes(groupId) ||
                                    (groupMembers !== null && groupMembers.has(pending.deviceId)))
                            ) {
                                hasOppositePendingInGroup = true;
                                break;
                            }
                        }
                        if (hasOppositePendingInGroup) {
                            uncovered.push(...activeMembers);
                            continue;
                        }
                    }
                    if (activeMembers.every((entry) => entry.alreadyInState)) {
                        this._stats.stateDeduplicated += activeMembers.length;
                        this.logger.debug(
                            `StormShaper: deduped groupcast ${targetState} -> group "${groupId}" (all ${activeMembers.length} devices already ${targetState})`,
                        );
                        continue;
                    }
                    if (groupcastsDispatchedInBatch > 0 && this.config.interGroupcastDelayMs > 0) {
                        await this._sleep(this.config.interGroupcastDelayMs);
                        if (this._stopped) return;
                        const stillActive = activeMembers.filter(
                            (entry) => this._getEpoch(entry.deviceId) === entry.epoch,
                        );
                        if (stillActive.length === 0) continue;
                        if (stillActive.length < activeMembers.length) {
                            uncovered.push(...stillActive);
                            continue;
                        }
                    }
                    groupcastsDispatchedInBatch += 1;
                    await this._dispatchGroupcast(groupId, targetState, activeMembers);
                }

                for (const entry of uncovered) {
                    if (this._stopped) return;
                    if (this._getEpoch(entry.deviceId) !== entry.epoch) continue;
                    if (entry.alreadyInState) {
                        this._stats.stateDeduplicated += 1;
                        this.logger.debug(
                            `StormShaper: deduped direct unicast ${entry.targetState} -> "${entry.deviceId}" (already ${entry.targetState})`,
                        );
                        continue;
                    }
                    this._enqueueDirectUnicast(entry);
                }
            }
        } finally {
            for (const entry of snapshot) {
                this._releaseAsync(entry.deviceId);
            }
            this._flushing = false;
            if (!this._stopped && this._pendingBatch.size > 0 && this._coalesceTimer === null) {
                void this._flushBatch();
            }
        }
    }

    /**
     * Greedily cover burst entries with qualifying Z2M groups.
     *
     * @param {Array<{ deviceId: string, targetState: 'ON' | 'OFF', groupIds: string[], epoch: number }>} entries
     * @param {Set<string> | null} [excludedGroups]
     */
    _planGroupcasts(entries, excludedGroups = null) {
        /** @type {Map<string, typeof entries>} */
        const candidates = new Map();
        for (const entry of entries) {
            for (const groupId of entry.groupIds) {
                if (excludedGroups && excludedGroups.has(groupId)) continue;
                let list = candidates.get(groupId);
                if (!list) {
                    list = [];
                    candidates.set(groupId, list);
                }
                list.push(entry);
            }
        }

        /** @type {Map<string, Set<string>>} */
        const knownMembersByGroup = new Map();
        if (typeof this.transport.getGroupMembers === 'function') {
            for (const groupId of candidates.keys()) {
                const members = this.transport.getGroupMembers(groupId);
                if (Array.isArray(members)) {
                    knownMembersByGroup.set(groupId, new Set(members));
                }
            }
        }

        const uncoveredSet = new Set(entries.map((e) => e.deviceId));
        /** @type {Array<{ groupId: string, members: typeof entries }>} */
        const selectedGroups = [];

        while (true) {
            let bestGroupId = null;
            let bestMembers = [];
            let bestTotalSize = Infinity;

            for (const [groupId, allMatching] of candidates) {
                const eligible = allMatching.filter((e) => uncoveredSet.has(e.deviceId));
                if (eligible.length < this.config.minCoalesceCount) continue;
                if (eligible.length < bestMembers.length) continue;

                const knownMembers = knownMembersByGroup.get(groupId);

                if (this.config.requireFullGroupMatch) {
                    if (!knownMembers || knownMembers.size === 0) continue;
                    const eligibleIds = new Set(eligible.map((e) => e.deviceId));
                    let allPresent = true;
                    for (const id of knownMembers) {
                        if (!eligibleIds.has(id)) {
                            allPresent = false;
                            break;
                        }
                    }
                    if (!allPresent) continue;
                }

                const totalSize = knownMembers ? knownMembers.size : eligible.length;
                const isBetter =
                    eligible.length > bestMembers.length ||
                    (eligible.length === bestMembers.length && totalSize < bestTotalSize) ||
                    (eligible.length === bestMembers.length && totalSize === bestTotalSize &&
                        bestGroupId !== null && groupId < bestGroupId);

                if (isBetter) {
                    bestGroupId = groupId;
                    bestMembers = eligible;
                    bestTotalSize = totalSize;
                }
            }

            if (bestGroupId === null) break;

            selectedGroups.push({ groupId: bestGroupId, members: bestMembers });
            for (const member of bestMembers) {
                uncoveredSet.delete(member.deviceId);
            }
            candidates.delete(bestGroupId);
        }

        const uncovered = entries.filter((e) => uncoveredSet.has(e.deviceId));
        return { selectedGroups, uncovered, knownMembersByGroup };
    }

    /**
     * Send a single Groupcast and schedule the staggered verification sweep.
     */
    async _dispatchGroupcast(groupId, targetState, members) {
        for (const entry of members) {
            this._acquireAsync(entry.deviceId);
        }
        try {
            if (this._stopped) return;

            // Pre-register passive confirmation tracking BEFORE sendGroupcast so fast
            // attributeReports arriving while sendGroupcast is still resolving are captured.
            for (const entry of members) {
                if (this._getEpoch(entry.deviceId) === entry.epoch) {
                    this._inflightGroupcast.set(entry.deviceId, {
                        targetState,
                        epoch: entry.epoch,
                        confirmed: false,
                    });
                }
            }

            let groupcastOk = false;
            try {
                await this._withRpcTimeout(
                    this.transport.sendGroupcast(
                        groupId,
                        targetState,
                        members.map((m) => m.deviceId),
                    ),
                    `sendGroupcast(${groupId})`,
                );
                groupcastOk = true;
                this._stats.groupcastsSent += 1;
                this.logger.debug(
                    `StormShaper: groupcast ${targetState} -> group "${groupId}" (${members.length} devices)`,
                );
            } catch (err) {
                if (err?.code === 'RPC_TIMEOUT') {
                    this._stats.rpcTimeouts += 1;
                }
                this.logger.warn(
                    `StormShaper: groupcast ${targetState} -> group "${groupId}" failed (${err?.message ?? err}); falling back to verification/unicast recovery`,
                );
            }

            if (this._stopped) return;

            const rawMaxVerify = this.config.maxGroupcastVerifications;
            const verifyCap =
                typeof rawMaxVerify === 'number' && rawMaxVerify > 0
                    ? Math.floor(rawMaxVerify)
                    : Infinity;
            let scheduledInGroupcast = 0;
            let cappedInGroupcast = 0;

            members.forEach((entry, index) => {
                const inflight = this._inflightGroupcast.get(entry.deviceId);
                if (inflight && inflight.epoch === entry.epoch) {
                    this._inflightGroupcast.delete(entry.deviceId);
                }
                if (this._getEpoch(entry.deviceId) !== entry.epoch) return;
                if (inflight && inflight.epoch === entry.epoch && inflight.confirmed) {
                    return;
                }
                if (groupcastOk && entry.alreadyInState) {
                    return;
                }
                if (scheduledInGroupcast >= verifyCap) {
                    cappedInGroupcast += 1;
                    return;
                }
                scheduledInGroupcast += 1;
                const delayMs = this.config.verifyDelayMs + index * this.config.staggerMs;
                this._scheduleVerification(entry.deviceId, targetState, entry.epoch, 0, delayMs);
            });

            if (cappedInGroupcast > 0) {
                this._stats.verificationsCapped += cappedInGroupcast;
                this.logger.debug(
                    `StormShaper: capped post-groupcast verification sweep for "${groupId}" at ${verifyCap} reads (${cappedInGroupcast} member(s) skipped)`,
                );
            }
        } finally {
            for (const entry of members) {
                const inflight = this._inflightGroupcast.get(entry.deviceId);
                if (inflight && inflight.epoch === entry.epoch) {
                    this._inflightGroupcast.delete(entry.deviceId);
                }
                this._releaseAsync(entry.deviceId);
            }
        }
    }

    _enqueueDirectUnicast(entry) {
        if (this._stopped || this._getEpoch(entry.deviceId) !== entry.epoch) return;
        this._unicastQueue.delete(entry.deviceId);
        this._unicastQueue.set(entry.deviceId, entry);
        this._drainUnicastQueue();
    }

    _drainUnicastQueue() {
        const limit = Math.max(1, Number(this.config.maxConcurrentUnicasts) || 1);
        while (!this._stopped && this._activeUnicasts < limit && this._unicastQueue.size > 0) {
            const first = this._unicastQueue.entries().next();
            if (first.done) break;
            const [deviceId, next] = first.value;
            this._unicastQueue.delete(deviceId);
            if (this._getEpoch(next.deviceId) !== next.epoch) {
                this._maybeCleanupEpoch(next.deviceId);
                continue;
            }
            this._activeUnicasts += 1;
            void this._dispatchDirectUnicast(next).finally(() => {
                this._activeUnicasts -= 1;
                this._drainUnicastQueue();
            });
        }
    }

    async _dispatchDirectUnicast(entry) {
        this._acquireAsync(entry.deviceId);
        try {
            if (this._stopped || this._getEpoch(entry.deviceId) !== entry.epoch) return;
            if (this._isInOfflineCooldown(entry.deviceId)) {
                this._stats.cooldownSkipped += 1;
                this.logger.debug(
                    `StormShaper: skipping direct unicast ${entry.targetState} -> "${entry.deviceId}" (offline cooldown)`,
                );
                return;
            }
            await this._withRpcTimeout(
                this.transport.sendUnicast(entry.deviceId, entry.targetState),
                `sendUnicast(${entry.deviceId})`,
            );
            this._recordRpcSuccess(entry.deviceId);
            this._stats.unicastsSent += 1;
        } catch (err) {
            if (err?.code === 'RPC_TIMEOUT') {
                this._recordRpcTimeout(entry.deviceId);
            }
            this.logger.warn(
                `StormShaper: direct unicast ${entry.targetState} -> "${entry.deviceId}" failed: ${err?.message ?? err}`,
            );
        } finally {
            this._releaseAsync(entry.deviceId);
        }
    }

    _scheduleVerification(deviceId, targetState, epoch, attempt, delayMs) {
        if (this._stopped || this._getEpoch(deviceId) !== epoch) return;
        if (this._isInOfflineCooldown(deviceId)) {
            this._stats.cooldownSkipped += 1;
            this.logger.debug(
                `StormShaper: skipping verification for "${deviceId}" (offline cooldown)`,
            );
            this._maybeCleanupEpoch(deviceId);
            return;
        }

        this._cancelDeviceTimer(deviceId, false);
        this._stats.verificationsScheduled += 1;

        const timer = this.timers.setTimeout(() => {
            this._deviceTimers.delete(deviceId);
            this._enqueueVerification(deviceId, targetState, epoch, attempt);
        }, delayMs);

        this._deviceTimers.set(deviceId, { timer, targetState, epoch, attempt });
    }

    _enqueueVerification(deviceId, targetState, epoch, attempt) {
        if (this._stopped || this._getEpoch(deviceId) !== epoch) {
            this._maybeCleanupEpoch(deviceId);
            return;
        }
        this._verifyQueue.delete(deviceId);
        this._verifyQueue.set(deviceId, { deviceId, targetState, epoch, attempt });
        this._drainVerificationQueue();
    }

    _drainVerificationQueue() {
        const limit = Math.max(1, Number(this.config.maxConcurrentVerifications) || 1);
        while (
            !this._stopped &&
            this._activeVerifications < limit &&
            this._verifyQueue.size > 0
        ) {
            const first = this._verifyQueue.entries().next();
            if (first.done) break;
            const [deviceId, next] = first.value;
            this._verifyQueue.delete(deviceId);
            if (this._getEpoch(next.deviceId) !== next.epoch) {
                this._maybeCleanupEpoch(next.deviceId);
                continue;
            }
            this._activeVerifications += 1;
            void this._runVerification(
                next.deviceId,
                next.targetState,
                next.epoch,
                next.attempt,
            ).finally(() => {
                this._activeVerifications -= 1;
                this._drainVerificationQueue();
            });
        }
    }

    async _runVerification(deviceId, targetState, epoch, attempt) {
        this._acquireAsync(deviceId);
        try {
            if (this._stopped || this._getEpoch(deviceId) !== epoch) return;
            if (this._isInOfflineCooldown(deviceId)) {
                this._stats.cooldownSkipped += 1;
                this.logger.debug(
                    `StormShaper: skipping queued verification for "${deviceId}" (offline cooldown)`,
                );
                return;
            }

            this._stats.verificationsRun += 1;

            let actualState = null;
            try {
                const raw = await this._withRpcTimeout(
                    this.transport.readState(deviceId),
                    `readState(${deviceId})`,
                );
                this._recordRpcSuccess(deviceId);
                actualState = normalizeState(raw);
            } catch (err) {
                if (err?.code === 'RPC_TIMEOUT') {
                    this._recordRpcTimeout(deviceId);
                }
                this.logger.warn(
                    `StormShaper: verify read failed for "${deviceId}" (attempt ${attempt}): ${err?.message ?? err}`,
                );
            }

            // Re-check epoch after async read: a newer command may have arrived mid-flight.
            if (this._stopped || this._getEpoch(deviceId) !== epoch) return;

            if (actualState === targetState) {
                if (attempt > 0) {
                    this._stats.healed += 1;
                    this.logger.info(
                        `StormShaper: healed "${deviceId}" -> ${targetState} after ${attempt} corrective unicast(s)`,
                    );
                    if (typeof this.transport.onHealed === 'function') {
                        try {
                            await this.transport.onHealed(deviceId, targetState);
                        } catch (err) {
                            this.logger.warn(
                                `StormShaper: onHealed hook for "${deviceId}" failed: ${err?.message ?? err}`,
                            );
                        }
                    }
                }
                return;
            }

            if (attempt >= this.config.maxRetries) {
                this._stats.exhausted += 1;
                this.logger.warn(
                    `StormShaper: "${deviceId}" still ${actualState ?? 'UNKNOWN'} (wanted ${targetState}) after ${this.config.maxRetries} retries`,
                );
                return;
            }

            if (this._isInOfflineCooldown(deviceId)) {
                this._stats.cooldownSkipped += 1;
                this.logger.debug(
                    `StormShaper: skipping corrective unicast -> "${deviceId}" (offline cooldown)`,
                );
                return;
            }

            const nextAttempt = attempt + 1;
            try {
                await this._withRpcTimeout(
                    this.transport.sendUnicast(deviceId, targetState),
                    `correctiveUnicast(${deviceId})`,
                );
                this._recordRpcSuccess(deviceId);
                this._stats.correctiveUnicastsSent += 1;
                this.logger.debug(
                    `StormShaper: corrective unicast #${nextAttempt} ${targetState} -> "${deviceId}" (reported ${actualState ?? 'UNKNOWN'})`,
                );
            } catch (err) {
                if (err?.code === 'RPC_TIMEOUT') {
                    this._recordRpcTimeout(deviceId);
                }
                this.logger.warn(
                    `StormShaper: corrective unicast #${nextAttempt} ${targetState} -> "${deviceId}" failed: ${err?.message ?? err}`,
                );
            }

            // Re-check epoch after async unicast before scheduling follow-up verification.
            if (this._stopped || this._getEpoch(deviceId) !== epoch) return;
            if (this._isInOfflineCooldown(deviceId)) {
                this._stats.cooldownSkipped += 1;
                return;
            }

            this._scheduleVerification(deviceId, targetState, epoch, nextAttempt, this.config.retryDelayMs);
        } finally {
            this._releaseAsync(deviceId);
        }
    }
}

/**
 * Zigbee2MQTT External Extension wrapper around StormShaperCore.
 *
 * Install into Zigbee2MQTT `<data>/external_extensions/storm_shaper.mjs`.
 */
export class StormShaperExtension {
    constructor(
        zigbee,
        mqtt,
        state,
        publishEntityState,
        eventBus,
        enableDisableExtensionOrSettings,
        restartCallbackOrLogger,
        addExtension,
        settings,
        logger,
    ) {
        // Z2M v2.x passes 10 args (enableDisableExtension, restartCallback, addExtension, settings, logger).
        // Legacy / minimal callers may pass 7 args (..., eventBus, settings, logger).
        const isV2Signature =
            arguments.length >= 8 ||
            typeof enableDisableExtensionOrSettings === 'function';
        const resolvedSettings = isV2Signature ? settings : enableDisableExtensionOrSettings;
        const resolvedLogger = isV2Signature ? logger : restartCallbackOrLogger;

        this.zigbee = zigbee;
        this.mqtt = mqtt;
        this.state = state;
        this.publishEntityState = publishEntityState;
        this.eventBus = eventBus;
        this.enableDisableExtension = isV2Signature ? enableDisableExtensionOrSettings : undefined;
        this.restartCallback = isV2Signature ? restartCallbackOrLogger : undefined;
        this.addExtension = isV2Signature ? addExtension : undefined;
        this.settings = resolvedSettings;
        this.logger = resolvedLogger ?? console;

        const userConfig =
            this.settings?.get?.()?.storm_shaper ??
            this.settings?.storm_shaper ??
            {};

        this.core = new StormShaperCore(
            {
                sendGroupcast: (groupId, targetState, memberIds) =>
                    this._sendGroupcast(groupId, targetState, memberIds),
                sendUnicast: (deviceId, targetState) => this._sendUnicast(deviceId, targetState),
                readState: (deviceId) => this._readState(deviceId),
                getGroupMembers: (groupId) => this._getGroupMembers(groupId),
                onHealed: (deviceId, targetState) => this._publishDeviceState(deviceId, targetState),
            },
            userConfig,
            globalThis,
            this.logger,
        );

        this._boundOnMQTTMessage = (data) => this._onMQTTMessage(data);
        this._boundOnDeviceMessage = (data) => this._onDeviceMessage(data);
        this._boundInvalidateTopologyCache = () => this._invalidateTopologyCache();
        this._boundOnEntityLifecycleEvent = (data) => this._onEntityLifecycleEvent(data);
        this._originalEmitMQTTMessage = null;
        this._wrappedEmitMQTTMessage = null;
        this._hadOwnEmitMQTTMessage = false;
        this._started = false;
        this._baseTopic = this._getBaseTopic();
        this._baseTopicPrefix = `${this._baseTopic}/`;
        /** @type {{ builtAt: number, deviceGroupsByIeee: Map<string, string[]>, deviceGroupsByName: Map<string, string[]>, groupMembersByName: Map<string, string[]> } | null} */
        this._topologyCache = null;
        /** @type {Map<string, { state: 'ON' | 'OFF', at: number }>} */
        this._recentStateAt = new Map();
    }

    async start() {
        if (this._started) return;
        this._started = true;
        this._invalidateTopologyCache();
        this._recentStateAt.clear();
        this.core.start();
        this._baseTopic = this._getBaseTopic();
        this._baseTopicPrefix = `${this._baseTopic}/`;

        this.logger.info?.(
            `StormShaper extension started (coalesce=${this.core.config.coalesceWindowMs}ms, ` +
            `verifyDelay=${this.core.config.verifyDelayMs}ms, stagger=${this.core.config.staggerMs}ms, ` +
            `maxRetries=${this.core.config.maxRetries})`,
        );

        if (typeof this.eventBus?.onGroupMembersChanged === 'function') {
            this.eventBus.onGroupMembersChanged(this, this._boundInvalidateTopologyCache);
        }
        if (typeof this.eventBus?.onGroupAdded === 'function') {
            this.eventBus.onGroupAdded(this, this._boundInvalidateTopologyCache);
        }
        if (typeof this.eventBus?.onGroupRemoved === 'function') {
            this.eventBus.onGroupRemoved(this, this._boundInvalidateTopologyCache);
        }
        if (typeof this.eventBus?.onEntityRenamed === 'function') {
            this.eventBus.onEntityRenamed(this, this._boundOnEntityLifecycleEvent);
        }
        if (typeof this.eventBus?.onEntityRemoved === 'function') {
            this.eventBus.onEntityRemoved(this, this._boundOnEntityLifecycleEvent);
        }
        if (typeof this.eventBus?.onDeviceLeave === 'function') {
            this.eventBus.onDeviceLeave(this, this._boundOnEntityLifecycleEvent);
        }
        if (typeof this.eventBus?.onDeviceRemoved === 'function') {
            this.eventBus.onDeviceRemoved(this, this._boundOnEntityLifecycleEvent);
        }
        if (typeof this.eventBus?.onDeviceMessage === 'function') {
            this.eventBus.onDeviceMessage(this, this._boundOnDeviceMessage);
        }

        if (typeof this.eventBus?.emitMQTTMessage === 'function') {
            const originalEmit = this.eventBus.emitMQTTMessage;
            const self = this;
            this._hadOwnEmitMQTTMessage = Object.prototype.hasOwnProperty.call(
                this.eventBus,
                'emitMQTTMessage',
            );
            this._originalEmitMQTTMessage = originalEmit;
            const wrapped = function (data) {
                if (self._started && self._wrappedEmitMQTTMessage === wrapped) {
                    try {
                        if (self._onMQTTMessage(data)) {
                            return;
                        }
                    } catch (err) {
                        self.logger.error?.(
                            `StormShaper: error intercepting MQTT message (${err?.message ?? err}); failing open`,
                        );
                    }
                }
                return originalEmit.call(this, data);
            };
            this._wrappedEmitMQTTMessage = wrapped;
            this.eventBus.emitMQTTMessage = wrapped;
        } else if (typeof this.eventBus?.onMQTTMessage === 'function') {
            this.eventBus.onMQTTMessage(this, this._boundOnMQTTMessage);
        } else if (typeof this.eventBus?.on === 'function') {
            this.eventBus.on('mqttMessage', this._boundOnMQTTMessage);
        }
    }

    async stop() {
        this._invalidateTopologyCache();
        this._recentStateAt.clear();
        if (!this._started) {
            this.core.stop();
            return;
        }
        this._started = false;
        this.core.stop();
        if (this._wrappedEmitMQTTMessage && this.eventBus) {
            if (this.eventBus.emitMQTTMessage === this._wrappedEmitMQTTMessage) {
                if (this._hadOwnEmitMQTTMessage) {
                    this.eventBus.emitMQTTMessage = this._originalEmitMQTTMessage;
                } else {
                    delete this.eventBus.emitMQTTMessage;
                }
            }
            this._originalEmitMQTTMessage = null;
            this._wrappedEmitMQTTMessage = null;
            this._hadOwnEmitMQTTMessage = false;
        }
        if (typeof this.eventBus?.removeListeners === 'function') {
            this.eventBus.removeListeners(this);
        } else if (typeof this.eventBus?.off === 'function') {
            this.eventBus.off('mqttMessage', this._boundOnMQTTMessage);
        }
        this.logger.info?.('StormShaper extension stopped');
    }

    _getBaseTopic() {
        return this.settings?.get?.()?.mqtt?.base_topic ?? 'zigbee2mqtt';
    }

    _onMQTTMessage(data) {
        if (!data || typeof data.topic !== 'string') return false;
        const topic = data.topic;

        const baseTopic = this._getBaseTopic();
        if (baseTopic !== this._baseTopic) {
            this._baseTopic = baseTopic;
            this._baseTopicPrefix = `${baseTopic}/`;
        }
        const prefix = this._baseTopicPrefix;
        if (!topic.startsWith(prefix)) return false;

        const relative = topic.slice(prefix.length);
        if (relative.startsWith('bridge/')) {
            if (
                relative.startsWith('bridge/request/group/') ||
                relative === 'bridge/request/device/rename' ||
                relative === 'bridge/request/device/remove'
            ) {
                this._invalidateTopologyCache();
            }
            return false;
        }

        if (!relative.endsWith('/set') && !relative.includes('/set/')) return false;

        let entityName = null;
        let payload = null;
        let subtopicAttr = null;

        if (relative.endsWith('/set')) {
            entityName = relative.slice(0, -'/set'.length);
            payload = this._parsePayload(data.message);
        } else {
            const subMatch = relative.match(SET_SUBTOPIC_RE);
            if (!subMatch) return false;
            entityName = subMatch[1];
            subtopicAttr = subMatch[2];
            if (subtopicAttr === 'state') {
                payload = { state: String(data.message ?? '').trim() };
            }
        }

        if (!entityName) return false;

        const entity = this.zigbee?.resolveEntity?.(entityName);
        if (!entity) return false;

        // If a direct group command arrives, supersede any pending per-member verifications.
        if (this._isGroupEntity(entity)) {
            const members = this._getGroupMembers(entity.name ?? entityName) ?? [];
            for (const memberId of members) {
                this._recentStateAt.delete(memberId);
                this.core.supersede(memberId);
            }
            return false;
        }

        const deviceId = entity.name ?? entityName;

        // Any non-state /set/<attribute> subtopic (e.g. /set/brightness, /set/color_temp)
        // supersedes pending verifications/retries immediately without intercepting.
        if (subtopicAttr !== null && subtopicAttr !== 'state') {
            this._recentStateAt.delete(deviceId);
            this.core.supersede(deviceId);
            return false;
        }

        if (!payload || typeof payload !== 'object') {
            this._recentStateAt.delete(deviceId);
            this.core.supersede(deviceId);
            return false;
        }

        const keys = Object.keys(payload);
        const isPureOnOff = keys.length === 1 && keys[0] === 'state';
        const normalized = isPureOnOff ? normalizeState(payload.state) : null;

        if (isPureOnOff && normalized !== null) {
            const groupIds = this._getDeviceGroups(deviceId, entity);
            if (groupIds.length > 0 && this._findOnOffEndpoint(entity)) {
                const alreadyInState = this._isRedundantStateCommand(deviceId, entity, normalized);
                if (!alreadyInState) {
                    const prev = this._recentStateAt.get(deviceId);
                    if (prev && prev.state !== normalized) {
                        this._recentStateAt.delete(deviceId);
                    }
                }
                return this.core.enqueue(deviceId, normalized, groupIds, { alreadyInState });
            }
        }

        // Any non-binary command (e.g. brightness slider drag, color_temp, transition)
        // or ungrouped device command supersedes pending verifications/retries immediately.
        this._recentStateAt.delete(deviceId);
        this.core.supersede(deviceId);
        return false;
    }

    _parsePayload(message) {
        if (message && typeof message === 'object') return message;
        if (typeof message !== 'string') return null;
        const trimmed = message.trim();
        if (!trimmed) return null;
        if (trimmed.startsWith('{')) {
            try {
                return JSON.parse(trimmed);
            } catch {
                return null;
            }
        }
        const state = normalizeState(trimmed);
        return state ? { state } : null;
    }

    _isGroupEntity(entity) {
        return entity?.constructor?.name === 'Group' ||
            (typeof entity?.isGroup === 'function' && entity.isGroup()) ||
            Array.isArray(entity?.zh?.members) ||
            Array.isArray(entity?.members);
    }

    _resolveGroup(groupId) {
        const entity = this.zigbee?.resolveEntity?.(groupId);
        if (!entity) {
            throw new Error(`Z2M group "${groupId}" not found`);
        }
        return entity;
    }

    _findOnOffEndpoint(entity) {
        if (!entity) return undefined;
        if (typeof entity.endpoint === 'function') {
            const endpoint = entity.endpoint();
            if (!endpoint) return undefined;
            if (
                typeof endpoint.supportsInputCluster === 'function' &&
                !endpoint.supportsInputCluster('genOnOff')
            ) {
                return undefined;
            }
            return endpoint;
        }
        const zh = entity.zh ?? entity;
        if (Array.isArray(zh.endpoints)) {
            return zh.endpoints.find((e) =>
                e && (typeof e.supportsInputCluster === 'function'
                    ? e.supportsInputCluster('genOnOff')
                    : true),
            );
        }
        if (typeof zh.getEndpoint === 'function') {
            const endpoint = zh.getEndpoint(1);
            if (!endpoint) return undefined;
            if (
                typeof endpoint.supportsInputCluster === 'function' &&
                !endpoint.supportsInputCluster('genOnOff')
            ) {
                return undefined;
            }
            return endpoint;
        }
        return undefined;
    }

    _resolveOnOffEndpoint(deviceId) {
        const entity = this.zigbee?.resolveEntity?.(deviceId);
        if (!entity) {
            throw new Error(`Z2M device "${deviceId}" not found`);
        }
        const endpoint = this._findOnOffEndpoint(entity);
        if (!endpoint) {
            throw new Error(`No genOnOff endpoint found for "${deviceId}"`);
        }
        return endpoint;
    }

    _invalidateTopologyCache() {
        this._topologyCache = null;
    }

    _onDeviceMessage(data) {
        if (!this._started || !data) return;
        if (data.type !== 'attributeReport' && data.type !== 'readResponse') return;
        if (data.cluster !== 'genOnOff') return;
        if (!data.data || data.data.onOff === undefined) return;

        let deviceId = data.device?.name ?? null;
        if (!deviceId) {
            const ieee = data.device?.ieeeAddr ?? data.device?.zh?.ieeeAddr;
            if (ieee && typeof this.zigbee?.resolveEntity === 'function') {
                deviceId = this.zigbee.resolveEntity(ieee)?.name ?? null;
            }
            if (!deviceId && ieee) {
                deviceId = ieee;
            }
        }
        if (deviceId) {
            this._recordRecentState(deviceId, data.data.onOff);
            this.core.confirmState(deviceId, data.data.onOff);
        }
    }

    _onEntityLifecycleEvent(data) {
        this._invalidateTopologyCache();
        const name = data?.from ?? data?.entity?.name ?? data?.name;
        if (typeof name === 'string') {
            this._recentStateAt.delete(name);
            this.core.supersede(name);
        }
    }

    _getCachedEntityState(entity) {
        if (!this.state || typeof this.state.get !== 'function' || !entity) {
            return null;
        }
        try {
            const cached = this.state.get(entity);
            if (!cached || typeof cached !== 'object') return null;
            return normalizeState(cached.state);
        } catch {
            return null;
        }
    }

    _recordRecentState(deviceId, rawState) {
        if (!deviceId) return;
        const normalized = normalizeState(rawState);
        if (!normalized) return;
        this._recentStateAt.set(deviceId, { state: normalized, at: Date.now() });
    }

    _isRedundantStateCommand(deviceId, entity, targetState) {
        const ttl = this.core.config.stateDedupTtlMs;
        if (!(typeof ttl === 'number' && ttl > 0)) return false;
        const cachedState = this._getCachedEntityState(entity);
        if (cachedState !== targetState) return false;
        const recent = this._recentStateAt.get(deviceId);
        if (!recent || recent.state !== targetState) return false;
        return (Date.now() - recent.at) < ttl;
    }

    _getTopologyCache() {
        const ttl = this.core.config.groupCacheTtlMs;
        if (!(typeof ttl === 'number' && ttl > 0)) {
            return null;
        }

        const now = Date.now();
        if (this._topologyCache && (now - this._topologyCache.builtAt) < ttl) {
            return this._topologyCache;
        }

        const deviceGroupSetsByIeee = new Map();
        const deviceGroupSetsByName = new Map();
        const groupMembersByName = new Map();

        const iter = typeof this.zigbee?.groupsIterator === 'function'
            ? this.zigbee.groupsIterator()
            : (this.zigbee?.groups?.() ?? []);

        for (const group of iter) {
            const groupName = group?.name;
            if (!groupName) continue;

            const members = group?.zh?.members ?? group?.members;
            if (!Array.isArray(members)) continue;

            const memberNameSet = new Set();
            for (const m of members) {
                const memberIeee = m?.getDevice?.()?.ieeeAddr ?? m?.deviceIeeeAddress ?? m?.ieeeAddr;
                let resolvedName = null;
                if (memberIeee && typeof this.zigbee?.resolveEntity === 'function') {
                    const dev = this.zigbee.resolveEntity(memberIeee);
                    if (dev?.name) {
                        resolvedName = dev.name;
                    }
                }
                const memberName = resolvedName ?? m?.name ?? null;

                if (memberIeee) {
                    let groups = deviceGroupSetsByIeee.get(memberIeee);
                    if (!groups) {
                        groups = new Set();
                        deviceGroupSetsByIeee.set(memberIeee, groups);
                    }
                    groups.add(groupName);
                }

                if (memberName) {
                    memberNameSet.add(memberName);
                    let groups = deviceGroupSetsByName.get(memberName);
                    if (!groups) {
                        groups = new Set();
                        deviceGroupSetsByName.set(memberName, groups);
                    }
                    groups.add(groupName);
                }

                if (m?.name && m.name !== memberName) {
                    let groups = deviceGroupSetsByName.get(m.name);
                    if (!groups) {
                        groups = new Set();
                        deviceGroupSetsByName.set(m.name, groups);
                    }
                    groups.add(groupName);
                }
            }

            groupMembersByName.set(groupName, [...memberNameSet]);
        }

        const deviceGroupsByIeee = new Map();
        for (const [ieee, groups] of deviceGroupSetsByIeee) {
            deviceGroupsByIeee.set(ieee, [...groups]);
        }
        const deviceGroupsByName = new Map();
        for (const [name, groups] of deviceGroupSetsByName) {
            deviceGroupsByName.set(name, [...groups]);
        }

        this._topologyCache = {
            builtAt: now,
            deviceGroupsByIeee,
            deviceGroupsByName,
            groupMembersByName,
        };
        return this._topologyCache;
    }

    _getDeviceGroups(deviceId, entity) {
        const ieeeAddr = entity?.ieeeAddr ?? entity?.zh?.ieeeAddr;
        const cache = this._getTopologyCache();
        if (cache) {
            const byIeee = ieeeAddr ? cache.deviceGroupsByIeee.get(ieeeAddr) : undefined;
            const byName = deviceId ? cache.deviceGroupsByName.get(deviceId) : undefined;
            if (byIeee && byName) {
                const merged = new Set(byIeee);
                for (const g of byName) merged.add(g);
                return [...merged];
            }
            if (byIeee) return [...byIeee];
            if (byName) return [...byName];
            return [];
        }

        const groups = [];
        const iter = typeof this.zigbee?.groupsIterator === 'function'
            ? this.zigbee.groupsIterator()
            : (this.zigbee?.groups?.() ?? []);

        for (const group of iter) {
            const members = group?.zh?.members ?? group?.members ?? [];
            const match = members.some((m) => {
                const memberIeee = m?.getDevice?.()?.ieeeAddr ?? m?.deviceIeeeAddress ?? m?.ieeeAddr;
                const memberName = m?.name;
                return (ieeeAddr && memberIeee === ieeeAddr) || memberName === deviceId;
            });
            if (match && group.name) {
                groups.push(group.name);
            }
        }
        return groups;
    }

    _getGroupMembers(groupId) {
        const cache = this._getTopologyCache();
        if (cache && cache.groupMembersByName.has(groupId)) {
            return [...cache.groupMembersByName.get(groupId)];
        }

        const group = this.zigbee?.resolveEntity?.(groupId);
        if (!group) return undefined;
        const members = group?.zh?.members ?? group?.members;
        if (!Array.isArray(members)) return undefined;

        const names = new Set();
        for (const m of members) {
            const ieee = m?.getDevice?.()?.ieeeAddr ?? m?.deviceIeeeAddress ?? m?.ieeeAddr;
            if (ieee && typeof this.zigbee?.resolveEntity === 'function') {
                const dev = this.zigbee.resolveEntity(ieee);
                if (dev?.name) {
                    names.add(dev.name);
                    continue;
                }
            }
            if (m?.name) names.add(m.name);
        }
        return [...names];
    }

    async _publishDeviceState(deviceName, targetState) {
        if (typeof this.publishEntityState !== 'function') return;
        const entity = this.zigbee?.resolveEntity?.(deviceName);
        if (!entity) return;
        try {
            await this.publishEntityState(entity, { state: targetState });
        } catch (err) {
            this.logger.warn?.(
                `StormShaper: publishEntityState("${deviceName}", { state: "${targetState}" }) failed: ${err?.message ?? err}`,
            );
        }
    }

    async _sendGroupcast(groupId, targetState, memberIds) {
        const group = this._resolveGroup(groupId);
        const cmd = targetState === 'ON' ? 'on' : 'off';
        const target = typeof group.command === 'function' ? group : group.zh;
        await target.command('genOnOff', cmd, {}, { disableDefaultResponse: true });
        const devicesToPublish = Array.isArray(memberIds) && memberIds.length > 0
            ? memberIds
            : (this._getGroupMembers(groupId) ?? []);
        for (const deviceName of devicesToPublish) {
            this._recordRecentState(deviceName, targetState);
        }
        await Promise.allSettled(
            devicesToPublish.map((deviceName) => this._publishDeviceState(deviceName, targetState)),
        );
    }

    async _sendUnicast(deviceId, targetState) {
        const endpoint = this._resolveOnOffEndpoint(deviceId);
        const cmd = targetState === 'ON' ? 'on' : 'off';
        await endpoint.command('genOnOff', cmd, {}, { disableDefaultResponse: true });
        this._recordRecentState(deviceId, targetState);
        await this._publishDeviceState(deviceId, targetState);
    }

    async _readState(deviceId) {
        const endpoint = this._resolveOnOffEndpoint(deviceId);
        const result = await endpoint.read('genOnOff', ['onOff']);
        const state = normalizeState(result?.onOff);
        if (state !== null) {
            this._recordRecentState(deviceId, state);
        }
        return state;
    }
}

export default StormShaperExtension;
