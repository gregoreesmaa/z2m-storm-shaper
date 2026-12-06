import test from 'node:test';
import assert from 'node:assert/strict';
import { DEFAULT_CONFIG, StormShaperCore, StormShaperExtension } from './storm_shaper.mjs';

/**
 * Deterministic virtual timer scheduler for testing StormShaperCore without wall-clock sleeps.
 */
class FakeClock {
    constructor() {
        this.now = 0;
        this._nextId = 1;
        /** @type {Map<number, { id: number, runAt: number, fn: () => void }>} */
        this._timers = new Map();
    }

    setTimeout(fn, delayMs) {
        const id = this._nextId++;
        this._timers.set(id, { id, runAt: this.now + Math.max(0, delayMs), fn });
        return id;
    }

    clearTimeout(id) {
        this._timers.delete(id);
    }

    get pendingCount() {
        return this._timers.size;
    }

    async flushMicrotasks(ticks = 8) {
        for (let i = 0; i < ticks; i++) {
            await Promise.resolve();
        }
    }

    /**
     * Advance virtual time by `deltaMs`, firing due timers in chronological order.
     */
    async advance(deltaMs) {
        const target = this.now + deltaMs;
        while (true) {
            let next = null;
            for (const entry of this._timers.values()) {
                if (entry.runAt <= target && (!next || entry.runAt < next.runAt || (entry.runAt === next.runAt && entry.id < next.id))) {
                    next = entry;
                }
            }
            if (!next) break;
            this._timers.delete(next.id);
            this.now = next.runAt;
            next.fn();
            await this.flushMicrotasks();
        }
        this.now = target;
        await this.flushMicrotasks();
    }
}

function makeBulbIds(count) {
    return Array.from({ length: count }, (_, i) => `bulb_${String(i + 1).padStart(2, '0')}`);
}

test('20-bulb burst coalesces into 1 Groupcast (not 20 unicasts) with staggered verification', async () => {
    const clock = new FakeClock();
    const bulbs = makeBulbIds(20);
    /** @type {Map<string, 'ON' | 'OFF'>} */
    const radioState = new Map(bulbs.map((id) => [id, 'ON']));

    const groupcasts = [];
    const unicasts = [];
    const readTimestamps = [];

    const core = new StormShaperCore(
        {
            async sendGroupcast(groupId, targetState) {
                groupcasts.push({ at: clock.now, groupId, targetState });
                for (const id of bulbs) radioState.set(id, targetState);
            },
            async sendUnicast(deviceId, targetState) {
                unicasts.push({ at: clock.now, deviceId, targetState });
                radioState.set(deviceId, targetState);
            },
            async readState(deviceId) {
                readTimestamps.push({ at: clock.now, deviceId });
                return radioState.get(deviceId);
            },
            getGroupMembers: () => bulbs,
        },
        { coalesceWindowMs: 100, verifyDelayMs: 200, staggerMs: 25, maxRetries: 2 },
        clock,
    );

    // Home Assistant fires 20 separate MQTT OFF commands over 20ms.
    for (let i = 0; i < bulbs.length; i++) {
        core.enqueue(bulbs[i], 'OFF', ['living_room']);
        await clock.advance(1);
    }

    // Before coalesce window expires (t=20ms), nothing has been sent yet.
    assert.equal(groupcasts.length, 0);
    assert.equal(unicasts.length, 0);

    // Advance to t=100ms: single Groupcast fires.
    await clock.advance(80);
    assert.equal(groupcasts.length, 1);
    assert.deepEqual(groupcasts[0], { at: 100, groupId: 'living_room', targetState: 'OFF' });
    assert.equal(unicasts.length, 0);

    // Advance through the full staggered verification sweep (200ms + 19*25ms = 675ms).
    await clock.advance(1000);

    assert.equal(unicasts.length, 0, 'healthy bulbs must not trigger any unicasts');
    assert.equal(readTimestamps.length, 20, 'all 20 bulbs should be verified');
    assert.equal(readTimestamps[0].at, 300, 'first read starts at flush + verifyDelayMs (100 + 200)');
    for (let i = 1; i < readTimestamps.length; i++) {
        assert.equal(
            readTimestamps[i].at - readTimestamps[i - 1].at,
            25,
            `verification read #${i} must be staggered by 25ms`,
        );
    }

    for (const id of bulbs) {
        assert.equal(radioState.get(id), 'OFF', `${id} must end OFF`);
    }
    assert.equal(clock.pendingCount, 0, 'no dangling timers after sweep completes');
    assert.equal(core.getStats().groupcastsSent, 1);
    assert.equal(core.getStats().correctiveUnicastsSent, 0);
});

test('1 stubborn bulb dropping Groupcast is detected and healed via corrective unicast (20/20 OFF)', async () => {
    const clock = new FakeClock();
    const bulbs = makeBulbIds(20);
    const stubbornBulb = 'bulb_13';
    /** @type {Map<string, 'ON' | 'OFF'>} */
    const radioState = new Map(bulbs.map((id) => [id, 'ON']));

    const groupcasts = [];
    const unicasts = [];

    const core = new StormShaperCore(
        {
            async sendGroupcast(groupId, targetState) {
                groupcasts.push({ at: clock.now, groupId, targetState });
                for (const id of bulbs) {
                    if (id !== stubbornBulb) {
                        radioState.set(id, targetState);
                    }
                    // stubbornBulb drops the unacknowledged Groupcast and stays ON!
                }
            },
            async sendUnicast(deviceId, targetState) {
                unicasts.push({ at: clock.now, deviceId, targetState });
                radioState.set(deviceId, targetState);
            },
            async readState(deviceId) {
                return radioState.get(deviceId);
            },
            getGroupMembers: () => bulbs,
        },
        { coalesceWindowMs: 100, verifyDelayMs: 200, staggerMs: 25, retryDelayMs: 150, maxRetries: 2 },
        clock,
    );

    for (const id of bulbs) {
        core.enqueue(id, 'OFF', ['living_room']);
    }

    // Flush Groupcast at t=100ms: 19/20 OFF, bulb_13 still ON.
    await clock.advance(100);
    assert.equal(groupcasts.length, 1);
    assert.equal(radioState.get(stubbornBulb), 'ON');

    // Run through verification sweep + follow-up confirmation.
    await clock.advance(1500);

    assert.equal(groupcasts.length, 1);
    assert.equal(unicasts.length, 1, 'only the single stubborn bulb should receive a corrective unicast');
    assert.equal(unicasts[0].deviceId, stubbornBulb);
    assert.equal(unicasts[0].targetState, 'OFF');
    assert.equal(unicasts[0].at, 100 + 200 + 12 * 25, 'corrective unicast fires when bulb_13 slot is verified');

    const offCount = [...radioState.values()].filter((s) => s === 'OFF').length;
    assert.equal(offCount, 20, '20/20 bulbs must be OFF after healing');

    const stats = core.getStats();
    assert.equal(stats.groupcastsSent, 1);
    assert.equal(stats.correctiveUnicastsSent, 1);
    assert.equal(stats.healed, 1);
    assert.equal(stats.exhausted, 0);
    assert.equal(clock.pendingCount, 0);
});

test('corrective unicasts are strictly bounded by maxRetries on unreachable bulb', async () => {
    const clock = new FakeClock();
    const bulbs = ['bulb_01', 'bulb_02'];
    const radioState = new Map([['bulb_01', 'ON'], ['bulb_02', 'ON']]);
    const unicasts = [];

    const core = new StormShaperCore(
        {
            async sendGroupcast(_groupId, targetState) {
                radioState.set('bulb_01', targetState);
                // bulb_02 is dead/unreachable and never changes state.
            },
            async sendUnicast(deviceId, targetState) {
                unicasts.push({ at: clock.now, deviceId, targetState });
            },
            async readState(deviceId) {
                return radioState.get(deviceId);
            },
            getGroupMembers: () => bulbs,
        },
        { coalesceWindowMs: 100, verifyDelayMs: 200, staggerMs: 25, retryDelayMs: 150, maxRetries: 2 },
        clock,
    );

    core.enqueue('bulb_01', 'OFF', ['office']);
    core.enqueue('bulb_02', 'OFF', ['office']);

    await clock.advance(2000);

    assert.equal(unicasts.length, 2, 'must stop strictly after maxRetries=2');
    assert.equal(core.getStats().correctiveUnicastsSent, 2);
    assert.equal(core.getStats().exhausted, 1);
    assert.equal(clock.pendingCount, 0);
});

test('newer opposite command cancels pending verification and retries (zero rubber-banding)', async () => {
    const clock = new FakeClock();
    const bulbs = makeBulbIds(5);
    const radioState = new Map(bulbs.map((id) => [id, 'ON']));
    const unicasts = [];

    const core = new StormShaperCore(
        {
            async sendGroupcast(_groupId, targetState) {
                for (const id of bulbs) {
                    if (id !== 'bulb_03') radioState.set(id, targetState);
                }
            },
            async sendUnicast(deviceId, targetState) {
                unicasts.push({ at: clock.now, deviceId, targetState });
                radioState.set(deviceId, targetState);
            },
            async readState(deviceId) {
                return radioState.get(deviceId);
            },
            getGroupMembers: () => bulbs,
        },
        { coalesceWindowMs: 100, verifyDelayMs: 200, staggerMs: 25, retryDelayMs: 150, maxRetries: 2 },
        clock,
    );

    // All 5 bulbs commanded OFF.
    for (const id of bulbs) core.enqueue(id, 'OFF', ['bedroom']);
    await clock.advance(100); // Groupcast OFF fires; verifications scheduled at t=300..400ms.

    // At t=200ms (before bulb_03's verification at t=350ms), user turns bulb_03 ON.
    await clock.advance(100);
    core.enqueue('bulb_03', 'ON', ['bedroom']);

    // Let everything drain completely.
    await clock.advance(1500);

    assert.equal(radioState.get('bulb_03'), 'ON', 'bulb_03 must stay ON and never rubber-band to OFF');
    const bulb3OffUnicasts = unicasts.filter((u) => u.deviceId === 'bulb_03' && u.targetState === 'OFF');
    assert.equal(bulb3OffUnicasts.length, 0, 'stale OFF corrective unicast must never be sent');
    assert.equal(core.getStats().verificationsCancelled >= 1, true);
    assert.equal(core.getStats().superseded >= 1, true);
    assert.equal(clock.pendingCount, 0);
});

test('in-flight readState superseded by slider drag does not rubber-band', async () => {
    const clock = new FakeClock();
    let resolveInFlightRead;
    const unicasts = [];

    const core = new StormShaperCore(
        {
            async sendGroupcast() {},
            async sendUnicast(deviceId, targetState) {
                unicasts.push({ deviceId, targetState });
            },
            readState(deviceId) {
                if (deviceId === 'bulb_02') {
                    return new Promise((resolve) => {
                        resolveInFlightRead = resolve;
                    });
                }
                return Promise.resolve('OFF');
            },
            getGroupMembers: () => ['bulb_01', 'bulb_02'],
        },
        { coalesceWindowMs: 100, verifyDelayMs: 200, staggerMs: 25, maxRetries: 2 },
        clock,
    );

    core.enqueue('bulb_01', 'OFF', ['hallway']);
    core.enqueue('bulb_02', 'OFF', ['hallway']);

    // Advance to t=325ms so bulb_02's readState is in-flight.
    await clock.advance(325);
    assert.equal(typeof resolveInFlightRead, 'function', 'bulb_02 readState should be in-flight');

    // User drags brightness slider while readState is awaiting radio response.
    core.supersede('bulb_02');

    // Now the stale radio response arrives claiming bulb_02 is ON.
    resolveInFlightRead('ON');
    await clock.advance(1000);

    assert.equal(unicasts.length, 0, 'stale in-flight read must be ignored after supersede');
    assert.equal(clock.pendingCount, 0);
});

test('StormShaperExtension integrates with Z2M eventBus and group.command API', async () => {
    const listeners = [];
    const groupCommands = [];
    const deviceStates = new Map([
        ['desk_1', 1],
        ['desk_2', 1],
        ['desk_3', 1],
    ]);

    const makeDevice = (name, ieeeAddr) => ({
        name,
        ieeeAddr,
        endpoint: () => ({
            async command(_cluster, cmd) {
                deviceStates.set(name, cmd === 'on' ? 1 : 0);
            },
            async read() {
                return { onOff: deviceStates.get(name) };
            },
        }),
    });

    const devices = new Map([
        ['desk_1', makeDevice('desk_1', '0x0001')],
        ['desk_2', makeDevice('desk_2', '0x0002')],
        ['desk_3', makeDevice('desk_3', '0x0003')],
    ]);

    const officeGroup = {
        name: 'office_lights',
        isGroup: () => true,
        zh: {
            members: [
                { deviceIeeeAddress: '0x0001', name: 'desk_1' },
                { deviceIeeeAddress: '0x0002', name: 'desk_2' },
                { deviceIeeeAddress: '0x0003', name: 'desk_3' },
            ],
            async command(cluster, cmd, payload, options) {
                groupCommands.push({ cluster, cmd, payload, options });
                for (const key of deviceStates.keys()) {
                    deviceStates.set(key, cmd === 'on' ? 1 : 0);
                }
            },
        },
    };

    const zigbee = {
        resolveEntity(id) {
            if (id === 'office_lights') return officeGroup;
            if (devices.has(id)) return devices.get(id);
            for (const dev of devices.values()) {
                if (dev.ieeeAddr === id) return dev;
            }
            return null;
        },
        groupsIterator: () => [officeGroup],
    };

    const eventBus = {
        onMQTTMessage(_owner, cb) {
            listeners.push(cb);
        },
        removeListeners() {
            listeners.length = 0;
        },
    };

    const settings = {
        get: () => ({
            mqtt: { base_topic: 'zigbee2mqtt' },
            storm_shaper: { coalesceWindowMs: 20, verifyDelayMs: 30, staggerMs: 5, retryDelayMs: 20 },
        }),
    };

    const ext = new StormShaperExtension(zigbee, null, null, null, eventBus, settings, {
        debug() {},
        info() {},
        warn() {},
        error() {},
    });

    await ext.start();
    assert.equal(listeners.length, 1);

    for (const name of ['desk_1', 'desk_2', 'desk_3']) {
        listeners[0]({ topic: `zigbee2mqtt/${name}/set`, message: '{"state":"OFF"}' });
    }

    await new Promise((r) => setTimeout(r, 120));

    assert.equal(groupCommands.length, 1);
    assert.deepEqual(groupCommands[0], {
        cluster: 'genOnOff',
        cmd: 'off',
        payload: {},
        options: { disableDefaultResponse: true },
    });

    await ext.stop();
    assert.equal(listeners.length, 0);
});

test('stop() mid-flush prevents remaining groupcasts and OFF polarity pass from firing', async () => {
    const clock = new FakeClock();
    const groupcasts = [];
    const unicasts = [];
    let resolveFirstGroupcast;

    const core = new StormShaperCore(
        {
            sendGroupcast(groupId, targetState) {
                groupcasts.push({ groupId, targetState });
                if (groupcasts.length === 1) {
                    return new Promise((resolve) => {
                        resolveFirstGroupcast = resolve;
                    });
                }
                return Promise.resolve();
            },
            async sendUnicast(deviceId, targetState) {
                unicasts.push({ deviceId, targetState });
            },
            async readState() {
                return 'ON';
            },
            getGroupMembers(groupId) {
                if (groupId === 'group_a') return ['a1', 'a2'];
                if (groupId === 'group_b') return ['b1', 'b2'];
                if (groupId === 'group_c') return ['c1', 'c2'];
                if (groupId === 'group_solo') return ['solo'];
                return [];
            },
        },
        { coalesceWindowMs: 100, verifyDelayMs: 200, staggerMs: 25, maxRetries: 2 },
        clock,
    );

    // Two ON groups + one OFF group + one uncovered device in the same coalesce batch.
    core.enqueue('a1', 'ON', ['group_a']);
    core.enqueue('a2', 'ON', ['group_a']);
    core.enqueue('b1', 'ON', ['group_b']);
    core.enqueue('b2', 'ON', ['group_b']);
    core.enqueue('c1', 'OFF', ['group_c']);
    core.enqueue('c2', 'OFF', ['group_c']);
    core.enqueue('solo', 'OFF', ['group_solo']);

    // Flush starts: first groupcast is in-flight.
    await clock.advance(100);
    assert.equal(groupcasts.length, 1);
    assert.equal(typeof resolveFirstGroupcast, 'function');

    // Call stop() while first groupcast is awaiting transport.
    core.stop();
    resolveFirstGroupcast();
    await clock.flushMicrotasks();
    await clock.advance(1000);

    assert.equal(groupcasts.length, 1, 'remaining ON and OFF groupcasts must not fire after stop()');
    assert.equal(unicasts.length, 0, 'uncovered unicasts must not fire after stop()');
    assert.equal(clock.pendingCount, 0, 'no verification timers should be scheduled after stop()');
});

test('superseding members mid-flush prevents stale subsequent groupcasts and OFF polarity pass', async () => {
    const clock = new FakeClock();
    const groupcasts = [];
    const unicasts = [];
    let resolveFirstGroupcast;

    const core = new StormShaperCore(
        {
            sendGroupcast(groupId, targetState) {
                groupcasts.push({ groupId, targetState });
                if (groupcasts.length === 1) {
                    return new Promise((resolve) => {
                        resolveFirstGroupcast = resolve;
                    });
                }
                return Promise.resolve();
            },
            async sendUnicast(deviceId, targetState) {
                unicasts.push({ deviceId, targetState });
            },
            async readState() {
                return 'ON';
            },
            getGroupMembers(groupId) {
                if (groupId === 'group_a') return ['a1', 'a2'];
                if (groupId === 'group_b') return ['b1', 'b2'];
                if (groupId === 'group_c') return ['c1', 'c2'];
                return [];
            },
        },
        { coalesceWindowMs: 100, verifyDelayMs: 200, staggerMs: 25, maxRetries: 2 },
        clock,
    );

    // group_a (ON) will dispatch first (alphabetical tiebreak), then group_b (ON), then group_c (OFF).
    core.enqueue('a1', 'ON', ['group_a']);
    core.enqueue('a2', 'ON', ['group_a']);
    core.enqueue('b1', 'ON', ['group_b']);
    core.enqueue('b2', 'ON', ['group_b']);
    core.enqueue('c1', 'OFF', ['group_c']);
    core.enqueue('c2', 'OFF', ['group_c']);

    await clock.advance(100);
    assert.equal(groupcasts.length, 1);
    assert.deepEqual(groupcasts[0], { groupId: 'group_a', targetState: 'ON' });

    // While group_a is in-flight, supersede b1 (partial group_b) and both c1 & c2 (all of group_c).
    core.supersede('b1');
    core.supersede('c1');
    core.supersede('c2');

    resolveFirstGroupcast();
    await clock.flushMicrotasks();

    assert.equal(groupcasts.length, 1, 'group_b and group_c must not fire groupcasts after members were superseded');
    assert.deepEqual(
        unicasts,
        [{ deviceId: 'b2', targetState: 'ON' }],
        'only the non-superseded sibling b2 should receive a direct unicast fallback',
    );
});

test('requireFullGroupMatch fails closed to unicasts when getGroupMembers is missing, non-array, or empty', async () => {
    const cases = [
        { name: 'missing getGroupMembers', getGroupMembers: undefined },
        { name: 'getGroupMembers returns undefined', getGroupMembers: () => undefined },
        { name: 'getGroupMembers returns null', getGroupMembers: () => null },
        { name: 'getGroupMembers returns empty array', getGroupMembers: () => [] },
    ];

    for (const tc of cases) {
        const clock = new FakeClock();
        const groupcasts = [];
        const unicasts = [];

        const transport = {
            async sendGroupcast(groupId, targetState) {
                groupcasts.push({ groupId, targetState });
            },
            async sendUnicast(deviceId, targetState) {
                unicasts.push({ deviceId, targetState });
            },
            async readState() {
                return 'OFF';
            },
        };
        if (tc.getGroupMembers !== undefined) {
            transport.getGroupMembers = tc.getGroupMembers;
        }

        const core = new StormShaperCore(
            transport,
            { coalesceWindowMs: 100, requireFullGroupMatch: true },
            clock,
        );

        core.enqueue('bulb_01', 'OFF', ['kitchen']);
        core.enqueue('bulb_02', 'OFF', ['kitchen']);

        await clock.advance(100);

        assert.equal(groupcasts.length, 0, `${tc.name}: must fail closed and not emit a groupcast`);
        assert.deepEqual(
            unicasts,
            [
                { deviceId: 'bulb_01', targetState: 'OFF' },
                { deviceId: 'bulb_02', targetState: 'OFF' },
            ],
            `${tc.name}: must fall back safely to direct unicasts`,
        );
    }

    // Positive control: when getGroupMembers returns the exact full member list, groupcast is allowed.
    const clock = new FakeClock();
    const groupcasts = [];
    const unicasts = [];
    const core = new StormShaperCore(
        {
            async sendGroupcast(groupId, targetState) {
                groupcasts.push({ groupId, targetState });
            },
            async sendUnicast(deviceId, targetState) {
                unicasts.push({ deviceId, targetState });
            },
            async readState() {
                return 'OFF';
            },
            getGroupMembers: () => ['bulb_01', 'bulb_02'],
        },
        { coalesceWindowMs: 100, requireFullGroupMatch: true },
        clock,
    );

    core.enqueue('bulb_01', 'OFF', ['kitchen']);
    core.enqueue('bulb_02', 'OFF', ['kitchen']);
    await clock.advance(100);

    assert.equal(groupcasts.length, 1, 'full match with valid getGroupMembers should emit groupcast');
    assert.equal(unicasts.length, 0);
});

test('StormShaperExtension intercepts emitMQTTMessage before Z2M Publish and passes through non-coalesced messages', async () => {
    const publishCalls = [];
    const groupCommands = [];
    const deviceStates = new Map([
        ['desk_1', 1],
        ['desk_2', 1],
        ['desk_3', 1],
        ['solo_lamp', 1],
    ]);

    const makeDevice = (name, ieeeAddr) => ({
        name,
        ieeeAddr,
        endpoint: () => ({
            async command(_cluster, cmd) {
                deviceStates.set(name, cmd === 'on' ? 1 : 0);
            },
            async read() {
                return { onOff: deviceStates.get(name) };
            },
        }),
    });

    const devices = new Map([
        ['desk_1', makeDevice('desk_1', '0x0001')],
        ['desk_2', makeDevice('desk_2', '0x0002')],
        ['desk_3', makeDevice('desk_3', '0x0003')],
        ['solo_lamp', makeDevice('solo_lamp', '0x0004')],
    ]);

    const officeGroup = {
        name: 'office_lights',
        isGroup: () => true,
        zh: {
            members: [
                { deviceIeeeAddress: '0x0001', name: 'desk_1' },
                { deviceIeeeAddress: '0x0002', name: 'desk_2' },
                { deviceIeeeAddress: '0x0003', name: 'desk_3' },
            ],
            async command(cluster, cmd, payload, options) {
                groupCommands.push({ cluster, cmd, payload, options });
                for (const key of ['desk_1', 'desk_2', 'desk_3']) {
                    deviceStates.set(key, cmd === 'on' ? 1 : 0);
                }
            },
        },
    };

    const zigbee = {
        resolveEntity(id) {
            if (id === 'office_lights') return officeGroup;
            if (devices.has(id)) return devices.get(id);
            for (const dev of devices.values()) {
                if (dev.ieeeAddr === id) return dev;
            }
            return null;
        },
        groupsIterator: () => [officeGroup],
    };

    const eventBus = {
        emitMQTTMessage(data) {
            publishCalls.push(data);
        },
    };
    const originalEmit = eventBus.emitMQTTMessage;

    const settings = {
        get: () => ({
            mqtt: { base_topic: 'zigbee2mqtt' },
            storm_shaper: {
                coalesceWindowMs: 20,
                verifyDelayMs: 30,
                staggerMs: 5,
                retryDelayMs: 20,
                requireFullGroupMatch: false,
            },
        }),
    };

    const ext = new StormShaperExtension(zigbee, null, null, null, eventBus, settings, {
        debug() {},
        info() {},
        warn() {},
        error() {},
    });

    await ext.start();
    assert.notEqual(eventBus.emitMQTTMessage, originalEmit, 'start() should wrap eventBus.emitMQTTMessage');

    // 1. Grouped pure ON/OFF commands (both /set and /set/state) are intercepted before Publish.
    eventBus.emitMQTTMessage({ topic: 'zigbee2mqtt/desk_1/set', message: '{"state":"OFF"}' });
    eventBus.emitMQTTMessage({ topic: 'zigbee2mqtt/desk_2/set/state', message: 'OFF' });
    eventBus.emitMQTTMessage({ topic: 'zigbee2mqtt/desk_3/set', message: '{"state":"OFF"}' });
    assert.equal(publishCalls.length, 0, 'Z2M Publish listener must NOT be invoked for coalesced grouped ON/OFF');

    // 2. Non-grouped device ON/OFF passes through to Publish.
    const soloMsg = { topic: 'zigbee2mqtt/solo_lamp/set', message: '{"state":"OFF"}' };
    eventBus.emitMQTTMessage(soloMsg);
    assert.equal(publishCalls.length, 1);
    assert.deepEqual(publishCalls[0], soloMsg);

    // 3. Non-pure-ON/OFF command passes through to Publish.
    const dimMsg = { topic: 'zigbee2mqtt/desk_1/set', message: '{"state":"ON","brightness":128}' };
    eventBus.emitMQTTMessage(dimMsg);
    assert.equal(publishCalls.length, 2);
    assert.deepEqual(publishCalls[1], dimMsg);

    await new Promise((r) => setTimeout(r, 120));
    assert.equal(groupCommands.length, 1, 'remaining grouped devices should still fire 1 Groupcast');
    assert.equal(groupCommands[0].cmd, 'off');

    // 4. stop() restores original emitMQTTMessage cleanly.
    await ext.stop();
    assert.equal(eventBus.emitMQTTMessage, originalEmit, 'stop() must restore original emitMQTTMessage');

    const postStopMsg = { topic: 'zigbee2mqtt/desk_2/set', message: '{"state":"ON"}' };
    eventBus.emitMQTTMessage(postStopMsg);
    assert.equal(publishCalls.length, 3, 'messages after stop() must pass through to original emitMQTTMessage');
});

test('StormShaperExtension /set/<attribute> subtopics (e.g. /set/brightness) supersede pending verifications', async () => {
    const publishCalls = [];
    const unicasts = [];
    const deviceStates = new Map([
        ['desk_1', 1],
        ['desk_2', 1],
    ]);

    const makeDevice = (name, ieeeAddr) => ({
        name,
        ieeeAddr,
        endpoint: () => ({
            async command(_cluster, cmd) {
                unicasts.push({ name, cmd });
                deviceStates.set(name, cmd === 'on' ? 1 : 0);
            },
            async read() {
                return { onOff: deviceStates.get(name) };
            },
        }),
    });

    const devices = new Map([
        ['desk_1', makeDevice('desk_1', '0x0001')],
        ['desk_2', makeDevice('desk_2', '0x0002')],
    ]);

    const officeGroup = {
        name: 'office_lights',
        isGroup: () => true,
        zh: {
            members: [
                { deviceIeeeAddress: '0x0001', name: 'desk_1' },
                { deviceIeeeAddress: '0x0002', name: 'desk_2' },
            ],
            async command() {
                // Simulate desk_1 dropping the groupcast (stays ON) while desk_2 turns OFF.
                deviceStates.set('desk_2', 0);
            },
        },
    };

    const zigbee = {
        resolveEntity(id) {
            if (id === 'office_lights') return officeGroup;
            if (devices.has(id)) return devices.get(id);
            for (const dev of devices.values()) {
                if (dev.ieeeAddr === id) return dev;
            }
            return null;
        },
        groupsIterator: () => [officeGroup],
    };

    const eventBus = {
        emitMQTTMessage(data) {
            publishCalls.push(data);
        },
    };

    const settings = {
        get: () => ({
            mqtt: { base_topic: 'zigbee2mqtt' },
            storm_shaper: { coalesceWindowMs: 20, verifyDelayMs: 60, staggerMs: 10, retryDelayMs: 20 },
        }),
    };

    const ext = new StormShaperExtension(zigbee, null, null, null, eventBus, settings, {
        debug() {},
        info() {},
        warn() {},
        error() {},
    });

    await ext.start();

    // Coalesce OFF for desk_1 + desk_2; after 20ms groupcast fires and verification is pending for 60ms.
    eventBus.emitMQTTMessage({ topic: 'zigbee2mqtt/desk_1/set', message: '{"state":"OFF"}' });
    eventBus.emitMQTTMessage({ topic: 'zigbee2mqtt/desk_2/set', message: '{"state":"OFF"}' });
    assert.equal(publishCalls.length, 0);

    // Wait for groupcast to flush and verification timers to be scheduled.
    await new Promise((r) => setTimeout(r, 40));
    assert.equal(ext.core.getPendingVerificationCount(), 2);

    // User drags brightness slider via /set/brightness on desk_1 before verification runs.
    const brightnessMsg = { topic: 'zigbee2mqtt/desk_1/set/brightness', message: '180' };
    eventBus.emitMQTTMessage(brightnessMsg);

    assert.equal(publishCalls.length, 1, '/set/brightness must pass through to Z2M Publish');
    assert.deepEqual(publishCalls[0], brightnessMsg);
    assert.equal(ext.core.getStats().superseded, 1, '/set/brightness must call supersede on desk_1');
    assert.equal(ext.core.getPendingVerificationCount(), 1, 'desk_1 pending verification must be cancelled');

    // Wait for desk_2 verification to finish and ensure desk_1 never gets rubber-banded to OFF.
    await new Promise((r) => setTimeout(r, 120));
    assert.equal(unicasts.length, 0, 'desk_1 must not receive stale corrective OFF unicast after /set/brightness');

    // Also verify group-level /set/<attribute> supersedes all group members and passes through.
    eventBus.emitMQTTMessage({ topic: 'zigbee2mqtt/desk_1/set', message: '{"state":"OFF"}' });
    eventBus.emitMQTTMessage({ topic: 'zigbee2mqtt/desk_2/set', message: '{"state":"OFF"}' });
    const groupColorMsg = { topic: 'zigbee2mqtt/office_lights/set/color_temp', message: '350' };
    eventBus.emitMQTTMessage(groupColorMsg);
    assert.equal(publishCalls.length, 2);
    assert.deepEqual(publishCalls[1], groupColorMsg);
    assert.equal(ext.core.getStats().superseded, 3, 'group /set/color_temp must supersede both members');

    await ext.stop();
});

test('opposite-polarity same-group burst (requireFullGroupMatch: false) excludes group and falls back to unicasts', async () => {
    // Case A: opposite-polarity member references the same group via entry.groupIds
    {
        const clock = new FakeClock();
        const radioState = new Map([
            ['bulb_01', 'ON'],
            ['bulb_02', 'ON'],
            ['bulb_03', 'OFF'],
        ]);
        const groupcasts = [];
        const unicasts = [];

        const core = new StormShaperCore(
            {
                async sendGroupcast(groupId, targetState) {
                    groupcasts.push({ groupId, targetState });
                    for (const id of radioState.keys()) radioState.set(id, targetState);
                },
                async sendUnicast(deviceId, targetState) {
                    unicasts.push({ deviceId, targetState });
                    radioState.set(deviceId, targetState);
                },
                async readState(deviceId) {
                    return radioState.get(deviceId);
                },
                getGroupMembers: () => ['bulb_01', 'bulb_02', 'bulb_03'],
            },
            { coalesceWindowMs: 100, requireFullGroupMatch: false },
            clock,
        );

        core.enqueue('bulb_01', 'OFF', ['living_room']);
        core.enqueue('bulb_02', 'OFF', ['living_room']);
        core.enqueue('bulb_03', 'ON', ['living_room']);

        await clock.advance(100);

        assert.equal(groupcasts.length, 0, 'group with opposite-polarity members must not be groupcast');
        assert.deepEqual(
            unicasts,
            [
                { deviceId: 'bulb_03', targetState: 'ON' },
                { deviceId: 'bulb_01', targetState: 'OFF' },
                { deviceId: 'bulb_02', targetState: 'OFF' },
            ],
            'all members must fall back to direct unicasts with exact target states',
        );
        assert.equal(radioState.get('bulb_01'), 'OFF');
        assert.equal(radioState.get('bulb_02'), 'OFF');
        assert.equal(radioState.get('bulb_03'), 'ON', 'bulb_03 must NOT be clobbered to OFF');
    }

    // Case B: opposite-polarity member omits groupId from entry.groupIds, detected via transport.getGroupMembers
    {
        const clock = new FakeClock();
        const radioState = new Map([
            ['bulb_01', 'ON'],
            ['bulb_02', 'ON'],
            ['bulb_03', 'OFF'],
        ]);
        const groupcasts = [];
        const unicasts = [];

        const core = new StormShaperCore(
            {
                async sendGroupcast(groupId, targetState) {
                    groupcasts.push({ groupId, targetState });
                    for (const id of radioState.keys()) radioState.set(id, targetState);
                },
                async sendUnicast(deviceId, targetState) {
                    unicasts.push({ deviceId, targetState });
                    radioState.set(deviceId, targetState);
                },
                async readState(deviceId) {
                    return radioState.get(deviceId);
                },
                getGroupMembers: (groupId) =>
                    groupId === 'living_room' ? ['bulb_01', 'bulb_02', 'bulb_03'] : undefined,
            },
            { coalesceWindowMs: 100, requireFullGroupMatch: false },
            clock,
        );

        core.enqueue('bulb_01', 'OFF', ['living_room']);
        core.enqueue('bulb_02', 'OFF', ['living_room']);
        core.enqueue('bulb_03', 'ON', []);

        await clock.advance(100);

        assert.equal(groupcasts.length, 0, 'getGroupMembers overlap must exclude group from groupcast');
        assert.equal(unicasts.length, 3);
        assert.equal(radioState.get('bulb_03'), 'ON');
    }
});

test('plain-text TOGGLE on /set supersedes pending verification and passes through', async () => {
    const publishCalls = [];
    const unicasts = [];
    const deviceStates = new Map([
        ['desk_1', 1],
        ['desk_2', 1],
    ]);

    const makeDevice = (name, ieeeAddr) => ({
        name,
        ieeeAddr,
        endpoint: () => ({
            async command(_cluster, cmd) {
                unicasts.push({ name, cmd });
                deviceStates.set(name, cmd === 'on' ? 1 : 0);
            },
            async read() {
                return { onOff: deviceStates.get(name) };
            },
        }),
    });

    const devices = new Map([
        ['desk_1', makeDevice('desk_1', '0x0001')],
        ['desk_2', makeDevice('desk_2', '0x0002')],
    ]);

    const officeGroup = {
        name: 'office_lights',
        isGroup: () => true,
        zh: {
            members: [
                { deviceIeeeAddress: '0x0001', name: 'desk_1' },
                { deviceIeeeAddress: '0x0002', name: 'desk_2' },
            ],
            async command() {
                // desk_1 drops groupcast (stays ON), desk_2 turns OFF.
                deviceStates.set('desk_2', 0);
            },
        },
    };

    const zigbee = {
        resolveEntity(id) {
            if (id === 'office_lights') return officeGroup;
            if (devices.has(id)) return devices.get(id);
            for (const dev of devices.values()) {
                if (dev.ieeeAddr === id) return dev;
            }
            return null;
        },
        groupsIterator: () => [officeGroup],
    };

    const eventBus = {
        emitMQTTMessage(data) {
            publishCalls.push(data);
        },
    };

    const settings = {
        get: () => ({
            mqtt: { base_topic: 'zigbee2mqtt' },
            storm_shaper: { coalesceWindowMs: 20, verifyDelayMs: 60, staggerMs: 10, retryDelayMs: 20 },
        }),
    };

    const ext = new StormShaperExtension(zigbee, null, null, null, eventBus, settings, {
        debug() {},
        info() {},
        warn() {},
        error() {},
    });

    await ext.start();

    eventBus.emitMQTTMessage({ topic: 'zigbee2mqtt/desk_1/set', message: '{"state":"OFF"}' });
    eventBus.emitMQTTMessage({ topic: 'zigbee2mqtt/desk_2/set', message: '{"state":"OFF"}' });
    assert.equal(publishCalls.length, 0);

    await new Promise((r) => setTimeout(r, 40));
    assert.equal(ext.core.getPendingVerificationCount(), 2);

    const toggleMsg = { topic: 'zigbee2mqtt/desk_1/set', message: 'TOGGLE' };
    eventBus.emitMQTTMessage(toggleMsg);

    assert.equal(publishCalls.length, 1, 'plain-text TOGGLE must pass through to Z2M Publish');
    assert.deepEqual(publishCalls[0], toggleMsg);
    assert.equal(ext.core.getStats().superseded, 1, 'plain-text TOGGLE must supersede desk_1');
    assert.equal(ext.core.getPendingVerificationCount(), 1, 'desk_1 pending verification must be cancelled');

    await new Promise((r) => setTimeout(r, 120));
    assert.equal(unicasts.length, 0, 'desk_1 must not receive stale corrective OFF unicast after TOGGLE');

    await ext.stop();
});

test('emitMQTTMessage fail-open, this-preservation, start() idempotency, stop->start restart, non-clobbering restore, and _epochs cleanup', async () => {
    // 1. Exception fail-open + `this` preservation + prototype-inherited emitMQTTMessage restore
    {
        const errors = [];
        const emitted = [];
        class ProtoEventBus {
            emitMQTTMessage(data) {
                emitted.push({ receiver: this, data });
                return 'orig-return';
            }
        }
        const eventBus = new ProtoEventBus();
        const zigbee = {
            resolveEntity() {
                throw new Error('boom in resolveEntity');
            },
        };
        const ext = new StormShaperExtension(zigbee, null, null, null, eventBus, null, {
            debug() {},
            info() {},
            warn() {},
            error(msg) {
                errors.push(msg);
            },
        });

        await ext.start();
        assert.equal(Object.prototype.hasOwnProperty.call(eventBus, 'emitMQTTMessage'), true);
        const firstWrapped = eventBus.emitMQTTMessage;

        // Idempotent start() on emitMQTTMessage mode
        await ext.start();
        assert.equal(eventBus.emitMQTTMessage, firstWrapped, 'second start() must not double-wrap emitMQTTMessage');

        const msg = { topic: 'zigbee2mqtt/lamp_1/set', message: '{"state":"ON"}' };
        const customReceiver = { tag: 'custom' };
        const ret = eventBus.emitMQTTMessage.call(customReceiver, msg);
        assert.equal(ret, 'orig-return');
        assert.equal(errors.length, 1, 'exception must be logged');
        assert.equal(emitted.length, 1, 'must fail open to original emitMQTTMessage');
        assert.equal(emitted[0].receiver, customReceiver, '`this` must be preserved');
        assert.deepEqual(emitted[0].data, msg);

        // stop() deletes shadowed own property for prototype-inherited emitMQTTMessage
        await ext.stop();
        assert.equal(
            Object.prototype.hasOwnProperty.call(eventBus, 'emitMQTTMessage'),
            false,
            'stop() must delete own property when emitMQTTMessage was inherited',
        );
        assert.equal(eventBus.emitMQTTMessage, ProtoEventBus.prototype.emitMQTTMessage);
    }

    // 2. Non-clobbering restore when another extension wrapped emitMQTTMessage after start()
    {
        const origCalls = [];
        const outerCalls = [];
        const eventBus = {
            emitMQTTMessage(data) {
                origCalls.push(data);
            },
        };
        const ext = new StormShaperExtension(
            { resolveEntity: () => null },
            null,
            null,
            null,
            eventBus,
            null,
            { debug() {}, info() {}, warn() {}, error() {} },
        );

        await ext.start();
        const stormWrapped = eventBus.emitMQTTMessage;
        const outerWrapped = function (data) {
            outerCalls.push(data);
            return stormWrapped.call(this, data);
        };
        eventBus.emitMQTTMessage = outerWrapped;

        await ext.stop();
        assert.equal(
            eventBus.emitMQTTMessage,
            outerWrapped,
            'stop() must not clobber an outer wrapper installed after StormShaper',
        );

        const msg = { topic: 'zigbee2mqtt/lamp_1/set', message: '{"state":"OFF"}' };
        eventBus.emitMQTTMessage(msg);
        assert.equal(outerCalls.length, 1);
        assert.equal(origCalls.length, 1, 'stopped wrapper must pass through to original emit');
    }

    // 3. start() idempotency on onMQTTMessage mode
    {
        const listeners = [];
        const eventBus = {
            onMQTTMessage(_owner, cb) {
                listeners.push(cb);
            },
            removeListeners() {
                listeners.length = 0;
            },
        };
        const ext = new StormShaperExtension(
            { resolveEntity: () => null },
            null,
            null,
            null,
            eventBus,
            null,
            { debug() {}, info() {}, warn() {}, error() {} },
        );

        await ext.start();
        await ext.start();
        assert.equal(listeners.length, 1, 'second start() must not register duplicate onMQTTMessage listener');
        await ext.stop();
        assert.equal(listeners.length, 0);
    }

    // 4. Clean stop() -> start() restart
    {
        const groupCommands = [];
        const deviceStates = new Map([
            ['desk_1', 1],
            ['desk_2', 1],
        ]);
        const makeDevice = (name, ieeeAddr) => ({
            name,
            ieeeAddr,
            endpoint: () => ({
                async command() {},
                async read() {
                    return { onOff: deviceStates.get(name) };
                },
            }),
        });
        const devices = new Map([
            ['desk_1', makeDevice('desk_1', '0x0001')],
            ['desk_2', makeDevice('desk_2', '0x0002')],
        ]);
        const group = {
            name: 'office_lights',
            isGroup: () => true,
            zh: {
                members: [
                    { deviceIeeeAddress: '0x0001', name: 'desk_1' },
                    { deviceIeeeAddress: '0x0002', name: 'desk_2' },
                ],
                async command(_c, cmd) {
                    groupCommands.push(cmd);
                    deviceStates.set('desk_1', cmd === 'on' ? 1 : 0);
                    deviceStates.set('desk_2', cmd === 'on' ? 1 : 0);
                },
            },
        };
        const zigbee = {
            resolveEntity(id) {
                if (id === 'office_lights') return group;
                return devices.get(id) ?? [...devices.values()].find((d) => d.ieeeAddr === id) ?? null;
            },
            groupsIterator: () => [group],
        };
        const publishCalls = [];
        const eventBus = {
            emitMQTTMessage(data) {
                publishCalls.push(data);
            },
        };
        const settings = {
            get: () => ({
                mqtt: { base_topic: 'zigbee2mqtt' },
                storm_shaper: { coalesceWindowMs: 20, verifyDelayMs: 25, staggerMs: 5, retryDelayMs: 20 },
            }),
        };
        const ext = new StormShaperExtension(zigbee, null, null, null, eventBus, settings, {
            debug() {},
            info() {},
            warn() {},
            error() {},
        });

        await ext.start();
        await ext.stop();
        await ext.start();

        eventBus.emitMQTTMessage({ topic: 'zigbee2mqtt/desk_1/set', message: '{"state":"OFF"}' });
        eventBus.emitMQTTMessage({ topic: 'zigbee2mqtt/desk_2/set', message: '{"state":"OFF"}' });
        assert.equal(publishCalls.length, 0, 'restarted extension must intercept grouped commands');

        await new Promise((r) => setTimeout(r, 100));
        assert.deepEqual(groupCommands, ['off'], 'restarted extension must flush groupcast cleanly');
        await ext.stop();
    }

    // 5. Bounded _epochs Map cleanup
    {
        const clock = new FakeClock();
        const radioState = new Map([
            ['b1', 'ON'],
            ['b2', 'ON'],
            ['solo', 'ON'],
        ]);
        const core = new StormShaperCore(
            {
                async sendGroupcast(_g, targetState) {
                    radioState.set('b1', targetState);
                    radioState.set('b2', targetState);
                },
                async sendUnicast(id, targetState) {
                    radioState.set(id, targetState);
                },
                async readState(id) {
                    return radioState.get(id);
                },
                getGroupMembers: (groupId) => (groupId === 'g1' ? ['b1', 'b2'] : ['solo']),
            },
            { coalesceWindowMs: 50, verifyDelayMs: 100, staggerMs: 10, retryDelayMs: 50, maxRetries: 1 },
            clock,
        );

        // Superseding unknown devices must not populate _epochs
        core.supersede('unknown_device_1');
        core.supersede('unknown_device_2');
        assert.equal(core._epochs.size, 0, 'supersede on unknown device must not leak into _epochs');

        // Enqueue group + solo device, run through full sweep
        core.enqueue('b1', 'OFF', ['g1']);
        core.enqueue('b2', 'OFF', ['g1']);
        core.enqueue('solo', 'OFF', ['g_solo']);
        assert.equal(core._epochs.size, 3);

        await clock.advance(50);
        // solo finished direct unicast -> cleaned up; b1 & b2 still have verification timers
        assert.equal(core._epochs.has('solo'), false, 'direct unicast device epoch must be cleaned up after flush');
        assert.equal(core._epochs.size, 2);

        await clock.advance(300);
        assert.equal(core._epochs.size, 0, 'all epochs must be cleaned up once verifications finish');
        assert.equal(core._activeAsync.size, 0, 'no active async refcounts may remain');

        // Superseding pending batch entry cleans up epoch immediately
        core.enqueue('b1', 'ON', ['g1']);
        assert.equal(core._epochs.size, 1);
        core.supersede('b1');
        assert.equal(core._epochs.size, 0, 'supersede of idle pending device must delete its epoch');

        // stop() clears _epochs
        core.enqueue('b1', 'ON', ['g1']);
        core.stop();
        assert.equal(core._epochs.size, 0, 'stop() must clear _epochs');
    }
});

test('sendGroupcast rejection triggers verification/unicast recovery and in-flight corrective sendUnicast respects supersede', async () => {
    // 1. sendGroupcast rejection recovery path
    {
        const clock = new FakeClock();
        const radioState = new Map([
            ['bulb_01', 'ON'],
            ['bulb_02', 'ON'],
        ]);
        const unicasts = [];

        const core = new StormShaperCore(
            {
                async sendGroupcast() {
                    throw new Error('MAC_NO_ACK');
                },
                async sendUnicast(deviceId, targetState) {
                    unicasts.push({ at: clock.now, deviceId, targetState });
                    radioState.set(deviceId, targetState);
                },
                async readState(deviceId) {
                    return radioState.get(deviceId);
                },
                getGroupMembers: () => ['bulb_01', 'bulb_02'],
            },
            { coalesceWindowMs: 100, verifyDelayMs: 200, staggerMs: 25, retryDelayMs: 150, maxRetries: 2 },
            clock,
        );

        core.enqueue('bulb_01', 'OFF', ['hallway']);
        core.enqueue('bulb_02', 'OFF', ['hallway']);

        await clock.advance(100);
        assert.equal(core.getStats().groupcastsSent, 0, 'rejected groupcast must not increment groupcastsSent');
        assert.equal(core.getPendingVerificationCount(), 2, 'verification sweep must still be scheduled after rejection');

        await clock.advance(1000);
        assert.equal(unicasts.length, 2, 'both bulbs must be healed via corrective unicasts');
        assert.equal(radioState.get('bulb_01'), 'OFF');
        assert.equal(radioState.get('bulb_02'), 'OFF');
        assert.equal(core.getStats().healed, 2);
        assert.equal(core._epochs.size, 0);
        assert.equal(clock.pendingCount, 0);
    }

    // 2. In-flight corrective sendUnicast superseded before completion cancels follow-up verification
    {
        const clock = new FakeClock();
        let resolveInFlightUnicast;
        let readCount = 0;

        const core = new StormShaperCore(
            {
                async sendGroupcast() {
                    // Both bulbs drop groupcast (stay ON)
                },
                sendUnicast(deviceId) {
                    if (deviceId === 'bulb_01') {
                        return new Promise((resolve) => {
                            resolveInFlightUnicast = resolve;
                        });
                    }
                    return Promise.resolve();
                },
                async readState(deviceId) {
                    readCount += 1;
                    return deviceId === 'bulb_01' ? 'ON' : 'OFF';
                },
                getGroupMembers: () => ['bulb_01', 'bulb_02'],
            },
            { coalesceWindowMs: 100, verifyDelayMs: 200, staggerMs: 25, retryDelayMs: 150, maxRetries: 2 },
            clock,
        );

        core.enqueue('bulb_01', 'OFF', ['hallway']);
        core.enqueue('bulb_02', 'OFF', ['hallway']);

        // Advance to t=300ms: bulb_01 reads ON and starts corrective sendUnicast (in-flight).
        await clock.advance(300);
        assert.equal(typeof resolveInFlightUnicast, 'function', 'bulb_01 corrective sendUnicast should be in-flight');

        // User supersedes bulb_01 while corrective sendUnicast is awaiting radio ACK.
        core.supersede('bulb_01');
        resolveInFlightUnicast();
        await clock.flushMicrotasks();

        // Advance past bulb_02 verification (t=325) and what would have been bulb_01 retry (t=450).
        const readsBeforeAdvance = readCount;
        await clock.advance(1000);

        assert.equal(readCount, readsBeforeAdvance + 1, 'only bulb_02 should run its verification; bulb_01 must not schedule a follow-up retry');
        assert.equal(core.getPendingVerificationCount(), 0);
        assert.equal(clock.pendingCount, 0);
        assert.equal(core._epochs.size, 0, 'bulb_01 epoch must be cleaned up after in-flight corrective unicast finishes');
    }
});

test('start() -> outer-wrap -> stop() -> start() never reactivates superseded inner wrapper', async () => {
    const origCalls = [];
    const outerCalls = [];
    const onMsgCalls = [];
    const supersedeCalls = [];

    const eventBus = {
        emitMQTTMessage(data) {
            origCalls.push(data);
        },
    };
    const lamp1 = { name: 'lamp_1', ieeeAddr: '0x0011' };
    const ext = new StormShaperExtension(
        { resolveEntity: (id) => (id === 'lamp_1' ? lamp1 : null) },
        null,
        null,
        null,
        eventBus,
        null,
        { debug() {}, info() {}, warn() {}, error() {} },
    );

    const origOnMQTTMessage = ext._onMQTTMessage.bind(ext);
    ext._onMQTTMessage = (data) => {
        onMsgCalls.push(data);
        return origOnMQTTMessage(data);
    };
    const origSupersede = ext.core.supersede.bind(ext.core);
    ext.core.supersede = (deviceId) => {
        supersedeCalls.push(deviceId);
        return origSupersede(deviceId);
    };

    // 1. Start installs inner wrapper; another extension wraps outside it.
    await ext.start();
    const innerWrapped = eventBus.emitMQTTMessage;
    const outerWrapped = function (data) {
        outerCalls.push(data);
        return innerWrapped.call(this, data);
    };
    eventBus.emitMQTTMessage = outerWrapped;

    // 2. Stop leaves outerWrapped intact; restart installs a fresh wrapper outside outerWrapped.
    await ext.stop();
    await ext.start();
    assert.notEqual(eventBus.emitMQTTMessage, innerWrapped);
    assert.notEqual(eventBus.emitMQTTMessage, outerWrapped);

    // 3. Pass-through message (/set/brightness) flows: newWrapped -> outerWrapped -> innerWrapped -> orig.
    //    Only newWrapped should invoke _onMQTTMessage / supersede (once, not twice).
    const msg = { topic: 'zigbee2mqtt/lamp_1/set/brightness', message: '180' };
    eventBus.emitMQTTMessage(msg);

    assert.equal(onMsgCalls.length, 1, '_onMQTTMessage must run only once per pass-through message');
    assert.equal(supersedeCalls.length, 1, 'supersede must run only once per pass-through message');
    assert.deepEqual(supersedeCalls, ['lamp_1']);
    assert.equal(outerCalls.length, 1, 'outer wrapper must still be called once');
    assert.equal(origCalls.length, 1, 'original emitMQTTMessage must be called once');
    assert.deepEqual(origCalls[0], msg);

    await ext.stop();
});

test('mid-flush supersede of 1 of 3 OFF-group members forces remaining 2 to direct unicasts (requireFullGroupMatch: false)', async () => {
    // Case A: superseded sibling references group_c via entry.groupIds
    {
        const clock = new FakeClock();
        const radioState = new Map([
            ['a1', 'OFF'],
            ['a2', 'OFF'],
            ['c1', 'ON'],
            ['c2', 'ON'],
            ['c3', 'ON'],
        ]);
        const groupcasts = [];
        const unicasts = [];
        let resolveOnGroupcast;

        const core = new StormShaperCore(
            {
                sendGroupcast(groupId, targetState) {
                    groupcasts.push({ groupId, targetState });
                    if (groupId === 'group_a') {
                        return new Promise((resolve) => {
                            resolveOnGroupcast = () => {
                                radioState.set('a1', targetState);
                                radioState.set('a2', targetState);
                                resolve();
                            };
                        });
                    }
                    if (groupId === 'group_c') {
                        for (const id of ['c1', 'c2', 'c3']) {
                            radioState.set(id, targetState);
                        }
                    }
                    return Promise.resolve();
                },
                async sendUnicast(deviceId, targetState) {
                    unicasts.push({ deviceId, targetState });
                    radioState.set(deviceId, targetState);
                },
                async readState(deviceId) {
                    return radioState.get(deviceId);
                },
                getGroupMembers: (groupId) =>
                    groupId === 'group_c' ? ['c1', 'c2', 'c3'] : ['a1', 'a2'],
            },
            { coalesceWindowMs: 100, requireFullGroupMatch: false },
            clock,
        );

        core.enqueue('a1', 'ON', ['group_a']);
        core.enqueue('a2', 'ON', ['group_a']);
        core.enqueue('c1', 'OFF', ['group_c']);
        core.enqueue('c2', 'OFF', ['group_c']);
        core.enqueue('c3', 'OFF', ['group_c']);

        // Flush starts: ON groupcast for group_a is in-flight.
        await clock.advance(100);
        assert.equal(groupcasts.length, 1);
        assert.deepEqual(groupcasts[0], { groupId: 'group_a', targetState: 'ON' });
        assert.equal(typeof resolveOnGroupcast, 'function');

        // While ON groupcast is in-flight, user supersedes c1 (e.g. brightness drag).
        core.supersede('c1');

        resolveOnGroupcast();
        await clock.flushMicrotasks();

        assert.equal(groupcasts.length, 1, 'group_c must NOT fire an OFF groupcast after c1 was superseded');
        assert.deepEqual(
            unicasts,
            [
                { deviceId: 'c2', targetState: 'OFF' },
                { deviceId: 'c3', targetState: 'OFF' },
            ],
            'remaining 2 active OFF members must fall back to direct unicasts',
        );
        assert.equal(radioState.get('c1'), 'ON', 'superseded sibling c1 must NOT be clobbered to OFF');
        assert.equal(radioState.get('c2'), 'OFF');
        assert.equal(radioState.get('c3'), 'OFF');
    }

    // Case B: superseded sibling omits group_c from entry.groupIds, caught via getGroupMembers overlap
    {
        const clock = new FakeClock();
        const radioState = new Map([
            ['a1', 'OFF'],
            ['a2', 'OFF'],
            ['c1', 'ON'],
            ['c2', 'ON'],
            ['c3', 'ON'],
        ]);
        const groupcasts = [];
        const unicasts = [];
        let resolveOnGroupcast;

        const core = new StormShaperCore(
            {
                sendGroupcast(groupId, targetState) {
                    groupcasts.push({ groupId, targetState });
                    if (groupId === 'group_a') {
                        return new Promise((resolve) => {
                            resolveOnGroupcast = () => {
                                radioState.set('a1', targetState);
                                radioState.set('a2', targetState);
                                resolve();
                            };
                        });
                    }
                    if (groupId === 'group_c') {
                        for (const id of ['c1', 'c2', 'c3']) {
                            radioState.set(id, targetState);
                        }
                    }
                    return Promise.resolve();
                },
                async sendUnicast(deviceId, targetState) {
                    unicasts.push({ deviceId, targetState });
                    radioState.set(deviceId, targetState);
                },
                async readState(deviceId) {
                    return radioState.get(deviceId);
                },
                getGroupMembers: (groupId) =>
                    groupId === 'group_c' ? ['c1', 'c2', 'c3'] : ['a1', 'a2'],
            },
            { coalesceWindowMs: 100, requireFullGroupMatch: false },
            clock,
        );

        core.enqueue('a1', 'ON', ['group_a']);
        core.enqueue('a2', 'ON', ['group_a']);
        core.enqueue('c1', 'OFF', []);
        core.enqueue('c2', 'OFF', ['group_c']);
        core.enqueue('c3', 'OFF', ['group_c']);

        await clock.advance(100);
        assert.equal(groupcasts.length, 1);

        core.supersede('c1');
        resolveOnGroupcast();
        await clock.flushMicrotasks();

        assert.equal(groupcasts.length, 1, 'getGroupMembers overlap with superseded c1 must exclude group_c');
        assert.deepEqual(
            unicasts,
            [
                { deviceId: 'c2', targetState: 'OFF' },
                { deviceId: 'c3', targetState: 'OFF' },
            ],
        );
        assert.equal(radioState.get('c1'), 'ON');
    }
});

test('topology cache reduces groupsIterator scans and invalidates immediately on bridge/request/group/members/add and Z2M events', async () => {
    let groupsIteratorCalls = 0;
    const publishCalls = [];
    const groupMembersChangedListeners = [];

    const makeDevice = (name, ieeeAddr) => ({
        name,
        ieeeAddr,
        endpoint: () => ({
            async command() {},
            async read() {
                return { onOff: 0 };
            },
        }),
    });

    const devices = new Map([
        ['desk_1', makeDevice('desk_1', '0x0001')],
        ['desk_2', makeDevice('desk_2', '0x0002')],
        ['desk_3', makeDevice('desk_3', '0x0003')],
        ['desk_4', makeDevice('desk_4', '0x0004')],
    ]);

    const officeGroup = {
        name: 'office_lights',
        isGroup: () => true,
        zh: {
            members: [
                { deviceIeeeAddress: '0x0001', name: 'desk_1' },
                { deviceIeeeAddress: '0x0002', name: 'desk_2' },
                { deviceIeeeAddress: '0x0003', name: 'desk_3' },
            ],
            async command() {},
        },
    };

    const hiddenGroup = {
        name: 'hidden_group',
        isGroup: () => true,
        zh: {
            members: [{ deviceIeeeAddress: '0x0001', name: 'desk_1' }],
            async command() {},
        },
    };

    const zigbee = {
        resolveEntity(id) {
            if (id === 'office_lights') return officeGroup;
            if (id === 'hidden_group') return hiddenGroup;
            if (devices.has(id)) return devices.get(id);
            for (const dev of devices.values()) {
                if (dev.ieeeAddr === id) return dev;
            }
            return null;
        },
        groupsIterator() {
            groupsIteratorCalls += 1;
            return [officeGroup];
        },
    };

    const eventBus = {
        emitMQTTMessage(data) {
            publishCalls.push(data);
        },
        onGroupMembersChanged(_owner, cb) {
            groupMembersChangedListeners.push(cb);
        },
        removeListeners() {
            groupMembersChangedListeners.length = 0;
        },
    };

    const settings = {
        get: () => ({
            mqtt: { base_topic: 'zigbee2mqtt' },
            storm_shaper: { coalesceWindowMs: 50, verifyDelayMs: 50, staggerMs: 5, groupCacheTtlMs: 5000 },
        }),
    };

    const ext = new StormShaperExtension(zigbee, null, null, null, eventBus, settings, {
        debug() {},
        info() {},
        warn() {},
        error() {},
    });

    await ext.start();
    assert.equal(groupMembersChangedListeners.length, 1);

    // 1. Multiple device lookups + _getGroupMembers hit the single-pass cache (only 1 groupsIterator scan).
    eventBus.emitMQTTMessage({ topic: 'zigbee2mqtt/desk_1/set', message: '{"state":"OFF"}' });
    eventBus.emitMQTTMessage({ topic: 'zigbee2mqtt/desk_2/set', message: '{"state":"OFF"}' });
    eventBus.emitMQTTMessage({ topic: 'zigbee2mqtt/desk_3/set', message: '{"state":"OFF"}' });
    assert.deepEqual(ext._getGroupMembers('office_lights'), ['desk_1', 'desk_2', 'desk_3']);
    assert.equal(groupsIteratorCalls, 1, 'cache hits must avoid repeated groupsIterator scans');
    assert.equal(publishCalls.length, 0);

    // Fallback: group missing from groupsIterator still resolves via resolveEntity.
    assert.deepEqual(ext._getGroupMembers('hidden_group'), ['desk_1']);
    assert.equal(groupsIteratorCalls, 1);

    // 2. bridge/request/group/members/add invalidates cache immediately and passes through to Z2M.
    officeGroup.zh.members.push({ deviceIeeeAddress: '0x0004', name: 'desk_4' });
    const addMemberMsg = {
        topic: 'zigbee2mqtt/bridge/request/group/members/add',
        message: '{"group":"office_lights","device":"desk_4"}',
    };
    eventBus.emitMQTTMessage(addMemberMsg);
    assert.equal(publishCalls.length, 1, 'bridge/request/group/members/add must pass through to Z2M');
    assert.deepEqual(publishCalls[0], addMemberMsg);

    // Next lookup rebuilds cache once and sees desk_4 in office_lights.
    eventBus.emitMQTTMessage({ topic: 'zigbee2mqtt/desk_4/set', message: '{"state":"OFF"}' });
    assert.equal(groupsIteratorCalls, 2, 'bridge/request/group/members/add must invalidate cache immediately');
    assert.equal(publishCalls.length, 1, 'desk_4 must now be intercepted as a member of office_lights');
    assert.deepEqual(ext._getGroupMembers('office_lights'), ['desk_1', 'desk_2', 'desk_3', 'desk_4']);
    assert.equal(groupsIteratorCalls, 2);

    // 3. Z2M topology event (onGroupMembersChanged) also invalidates cache immediately.
    groupMembersChangedListeners[0]();
    assert.deepEqual(ext._getGroupMembers('office_lights'), ['desk_1', 'desk_2', 'desk_3', 'desk_4']);
    assert.equal(groupsIteratorCalls, 3, 'onGroupMembersChanged must invalidate cache');

    await ext.stop();

    // 4. groupCacheTtlMs: 0 disables caching completely.
    groupsIteratorCalls = 0;
    const uncachedExt = new StormShaperExtension(
        zigbee,
        null,
        null,
        null,
        { emitMQTTMessage() {} },
        { get: () => ({ mqtt: { base_topic: 'zigbee2mqtt' }, storm_shaper: { groupCacheTtlMs: 0 } }) },
        { debug() {}, info() {}, warn() {}, error() {} },
    );
    await uncachedExt.start();
    uncachedExt._getDeviceGroups('desk_1', devices.get('desk_1'));
    uncachedExt._getDeviceGroups('desk_2', devices.get('desk_2'));
    assert.equal(groupsIteratorCalls, 2, 'groupCacheTtlMs: 0 must bypass topology cache');
    await uncachedExt.stop();
});

test('mid-flush supersede of overlapping group member blocks subsequent groupcast and falls back to unicasts', async () => {
    // Case 1: Overlap known via entry.groupIds (group_a: [a1, a2, a3], group_b: [a1, b1, b2]).
    {
        const clock = new FakeClock();
        const groupcasts = [];
        const unicasts = [];
        let resolveGroupA;

        const core = new StormShaperCore(
            {
                sendGroupcast(groupId, targetState) {
                    groupcasts.push({ groupId, targetState });
                    if (groupId === 'group_a') {
                        return new Promise((resolve) => {
                            resolveGroupA = resolve;
                        });
                    }
                    return Promise.resolve();
                },
                async sendUnicast(deviceId, targetState) {
                    unicasts.push({ deviceId, targetState });
                },
                async readState() {
                    return 'ON';
                },
            },
            { coalesceWindowMs: 100, verifyDelayMs: 200, staggerMs: 25, maxRetries: 2, requireFullGroupMatch: false },
            clock,
        );

        core.enqueue('a1', 'ON', ['group_a', 'group_b']);
        core.enqueue('a2', 'ON', ['group_a']);
        core.enqueue('a3', 'ON', ['group_a']);
        core.enqueue('b1', 'ON', ['group_b']);
        core.enqueue('b2', 'ON', ['group_b']);

        await clock.advance(100);
        assert.deepEqual(groupcasts, [{ groupId: 'group_a', targetState: 'ON' }]);

        // Supersede a1 while group_a is in-flight; group_b's planned members are [b1, b2]
        // but firing group_b would physically clobber superseded a1.
        core.supersede('a1');
        resolveGroupA();
        await clock.flushMicrotasks();

        assert.deepEqual(
            groupcasts,
            [{ groupId: 'group_a', targetState: 'ON' }],
            'group_b must NOT groupcast after overlapping member a1 was superseded mid-flush (via groupIds)',
        );
        assert.deepEqual(
            unicasts,
            [
                { deviceId: 'b1', targetState: 'ON' },
                { deviceId: 'b2', targetState: 'ON' },
            ],
            'b1 and b2 must fall back to direct ON unicasts',
        );
    }

    // Case 2: Overlap known via transport.getGroupMembers (group_a: [a1, a2], group_b: [a1, b1, b2]).
    {
        const clock = new FakeClock();
        const groupcasts = [];
        const unicasts = [];
        let resolveGroupA;

        const core = new StormShaperCore(
            {
                sendGroupcast(groupId, targetState) {
                    groupcasts.push({ groupId, targetState });
                    if (groupId === 'group_a') {
                        return new Promise((resolve) => {
                            resolveGroupA = resolve;
                        });
                    }
                    return Promise.resolve();
                },
                async sendUnicast(deviceId, targetState) {
                    unicasts.push({ deviceId, targetState });
                },
                async readState() {
                    return 'ON';
                },
                getGroupMembers(groupId) {
                    if (groupId === 'group_a') return ['a1', 'a2'];
                    if (groupId === 'group_b') return ['a1', 'b1', 'b2'];
                    return [];
                },
            },
            { coalesceWindowMs: 100, verifyDelayMs: 200, staggerMs: 25, maxRetries: 2, requireFullGroupMatch: false },
            clock,
        );

        core.enqueue('a1', 'ON', ['group_a']);
        core.enqueue('a2', 'ON', ['group_a']);
        core.enqueue('b1', 'ON', ['group_b']);
        core.enqueue('b2', 'ON', ['group_b']);

        await clock.advance(100);
        assert.deepEqual(groupcasts, [{ groupId: 'group_a', targetState: 'ON' }]);

        core.supersede('a1');
        resolveGroupA();
        await clock.flushMicrotasks();

        assert.deepEqual(
            groupcasts,
            [{ groupId: 'group_a', targetState: 'ON' }],
            'group_b must NOT groupcast after overlapping member a1 was superseded mid-flush (via getGroupMembers)',
        );
        assert.deepEqual(
            unicasts,
            [
                { deviceId: 'b1', targetState: 'ON' },
                { deviceId: 'b2', targetState: 'ON' },
            ],
            'b1 and b2 must fall back to direct ON unicasts',
        );
    }
});

test('mid-flush opposite-polarity pending enqueue blocks subsequent groupcast and falls back to unicasts', async () => {
    // Case 1: c1 references group_b via pending.groupIds (group_a: [a1, a2], group_b: [b1, b2, c1]).
    {
        const clock = new FakeClock();
        const groupcasts = [];
        const unicasts = [];
        let resolveGroupA;

        const core = new StormShaperCore(
            {
                sendGroupcast(groupId, targetState) {
                    groupcasts.push({ groupId, targetState });
                    if (groupId === 'group_a') {
                        return new Promise((resolve) => {
                            resolveGroupA = resolve;
                        });
                    }
                    return Promise.resolve();
                },
                async sendUnicast(deviceId, targetState) {
                    unicasts.push({ deviceId, targetState });
                },
                async readState() {
                    return 'ON';
                },
            },
            { coalesceWindowMs: 100, verifyDelayMs: 200, staggerMs: 25, maxRetries: 2, requireFullGroupMatch: false },
            clock,
        );

        core.enqueue('a1', 'ON', ['group_a']);
        core.enqueue('a2', 'ON', ['group_a']);
        core.enqueue('b1', 'ON', ['group_b']);
        core.enqueue('b2', 'ON', ['group_b']);

        await clock.advance(100);
        assert.deepEqual(groupcasts, [{ groupId: 'group_a', targetState: 'ON' }]);

        // While group_a is awaiting, enqueue opposite-polarity c1 OFF into _pendingBatch.
        core.enqueue('c1', 'OFF', ['group_b']);
        resolveGroupA();
        await clock.flushMicrotasks();

        assert.deepEqual(
            groupcasts,
            [{ groupId: 'group_a', targetState: 'ON' }],
            'group_b must NOT groupcast when c1 OFF is pending in _pendingBatch (via groupIds)',
        );
        assert.deepEqual(
            unicasts,
            [
                { deviceId: 'b1', targetState: 'ON' },
                { deviceId: 'b2', targetState: 'ON' },
            ],
            'b1 and b2 must fall back to direct ON unicasts',
        );
    }

    // Case 2: c1 omits group_b in groupIds, detected via transport.getGroupMembers.
    {
        const clock = new FakeClock();
        const groupcasts = [];
        const unicasts = [];
        let resolveGroupA;

        const core = new StormShaperCore(
            {
                sendGroupcast(groupId, targetState) {
                    groupcasts.push({ groupId, targetState });
                    if (groupId === 'group_a') {
                        return new Promise((resolve) => {
                            resolveGroupA = resolve;
                        });
                    }
                    return Promise.resolve();
                },
                async sendUnicast(deviceId, targetState) {
                    unicasts.push({ deviceId, targetState });
                },
                async readState() {
                    return 'ON';
                },
                getGroupMembers(groupId) {
                    if (groupId === 'group_a') return ['a1', 'a2'];
                    if (groupId === 'group_b') return ['b1', 'b2', 'c1'];
                    return [];
                },
            },
            { coalesceWindowMs: 100, verifyDelayMs: 200, staggerMs: 25, maxRetries: 2, requireFullGroupMatch: false },
            clock,
        );

        core.enqueue('a1', 'ON', ['group_a']);
        core.enqueue('a2', 'ON', ['group_a']);
        core.enqueue('b1', 'ON', ['group_b']);
        core.enqueue('b2', 'ON', ['group_b']);

        await clock.advance(100);
        assert.deepEqual(groupcasts, [{ groupId: 'group_a', targetState: 'ON' }]);

        // While group_a is awaiting, enqueue opposite-polarity c1 OFF without groupIds.
        core.enqueue('c1', 'OFF', []);
        resolveGroupA();
        await clock.flushMicrotasks();

        assert.deepEqual(
            groupcasts,
            [{ groupId: 'group_a', targetState: 'ON' }],
            'group_b must NOT groupcast when c1 OFF is pending in _pendingBatch (via getGroupMembers)',
        );
        assert.deepEqual(
            unicasts,
            [
                { deviceId: 'b1', targetState: 'ON' },
                { deviceId: 'b2', targetState: 'ON' },
            ],
            'b1 and b2 must fall back to direct ON unicasts',
        );
    }
});

test('StormShaperExtension supports Z2M v2.x 10-arg constructor, custom base_topic, logger, and onEntityRemoved/onDeviceLeave cache invalidation', async () => {
    const publishCalls = [];
    const groupCommands = [];
    const logMessages = { debug: [], info: [], warn: [], error: [] };
    const eventListeners = {
        groupMembersChanged: [],
        entityRenamed: [],
        entityRemoved: [],
        deviceLeave: [],
    };
    let removeListenersOwner = null;
    let groupsIteratorCalls = 0;

    const deviceStates = new Map([
        ['desk_1', 1],
        ['desk_2', 1],
    ]);

    const makeDevice = (name, ieeeAddr) => ({
        name,
        ieeeAddr,
        endpoint: () => ({
            async command(_cluster, cmd) {
                deviceStates.set(name, cmd === 'on' ? 1 : 0);
            },
            async read() {
                return { onOff: deviceStates.get(name) };
            },
        }),
    });

    const devices = new Map([
        ['desk_1', makeDevice('desk_1', '0x0001')],
        ['desk_2', makeDevice('desk_2', '0x0002')],
    ]);

    const officeGroup = {
        name: 'office_lights',
        isGroup: () => true,
        zh: {
            members: [
                { deviceIeeeAddress: '0x0001', name: 'desk_1' },
                { deviceIeeeAddress: '0x0002', name: 'desk_2' },
            ],
            async command(cluster, cmd, payload, options) {
                groupCommands.push({ cluster, cmd, payload, options });
                for (const key of deviceStates.keys()) {
                    deviceStates.set(key, cmd === 'on' ? 1 : 0);
                }
            },
        },
    };

    const zigbee = {
        resolveEntity(id) {
            if (id === 'office_lights') return officeGroup;
            if (devices.has(id)) return devices.get(id);
            for (const dev of devices.values()) {
                if (dev.ieeeAddr === id) return dev;
            }
            return null;
        },
        groupsIterator() {
            groupsIteratorCalls += 1;
            return [officeGroup];
        },
    };

    const eventBus = {
        emitMQTTMessage(data) {
            publishCalls.push(data);
        },
        onGroupMembersChanged(_owner, cb) {
            eventListeners.groupMembersChanged.push(cb);
        },
        onEntityRenamed(_owner, cb) {
            eventListeners.entityRenamed.push(cb);
        },
        onEntityRemoved(_owner, cb) {
            eventListeners.entityRemoved.push(cb);
        },
        onDeviceLeave(_owner, cb) {
            eventListeners.deviceLeave.push(cb);
        },
        removeListeners(owner) {
            removeListenersOwner = owner;
            for (const list of Object.values(eventListeners)) {
                list.length = 0;
            }
        },
    };

    const enableDisableExtension = () => {};
    const restartCallback = () => {};
    const addExtension = () => {};
    const settings = {
        get: () => ({
            mqtt: { base_topic: 'my_z2m' },
            storm_shaper: {
                coalesceWindowMs: 25,
                verifyDelayMs: 35,
                staggerMs: 7,
                retryDelayMs: 20,
                maxRetries: 3,
                groupCacheTtlMs: 60000,
            },
        }),
    };
    const logger = {
        debug: (msg) => logMessages.debug.push(msg),
        info: (msg) => logMessages.info.push(msg),
        warn: (msg) => logMessages.warn.push(msg),
        error: (msg) => logMessages.error.push(msg),
    };

    // Instantiate with exact Z2M v2.x 10 positional arguments.
    const ext = new StormShaperExtension(
        zigbee,
        null,
        null,
        null,
        eventBus,
        enableDisableExtension,
        restartCallback,
        addExtension,
        settings,
        logger,
    );

    assert.equal(ext.settings, settings);
    assert.equal(ext.logger, logger);
    assert.equal(ext.enableDisableExtension, enableDisableExtension);
    assert.equal(ext.restartCallback, restartCallback);
    assert.equal(ext.addExtension, addExtension);
    assert.equal(ext.core.config.coalesceWindowMs, 25);
    assert.equal(ext.core.config.verifyDelayMs, 35);
    assert.equal(ext.core.config.staggerMs, 7);
    assert.equal(ext.core.config.maxRetries, 3);
    assert.equal(ext.core.config.groupCacheTtlMs, 60000);

    await ext.start();

    assert.equal(logMessages.info.length, 1, 'start() should log through resolved v2 logger');
    assert.match(logMessages.info[0], /coalesce=25ms/);
    assert.equal(eventListeners.groupMembersChanged.length, 1);
    assert.equal(eventListeners.entityRenamed.length, 1);
    assert.equal(eventListeners.entityRemoved.length, 1);
    assert.equal(eventListeners.deviceLeave.length, 1);

    // Default zigbee2mqtt base topic must NOT be intercepted when base_topic is 'my_z2m'.
    const wrongBaseMsg = { topic: 'zigbee2mqtt/desk_1/set', message: '{"state":"OFF"}' };
    eventBus.emitMQTTMessage(wrongBaseMsg);
    assert.equal(publishCalls.length, 1);
    assert.deepEqual(publishCalls[0], wrongBaseMsg);
    assert.equal(groupsIteratorCalls, 0);

    // Custom base_topic 'my_z2m' messages are intercepted and populate the topology cache once.
    eventBus.emitMQTTMessage({ topic: 'my_z2m/desk_1/set', message: '{"state":"OFF"}' });
    eventBus.emitMQTTMessage({ topic: 'my_z2m/desk_2/set', message: '{"state":"OFF"}' });
    assert.equal(publishCalls.length, 1, 'my_z2m grouped ON/OFF commands must be intercepted');
    assert.equal(groupsIteratorCalls, 1, 'topology cache should build once and serve second device from cache');

    await new Promise((r) => setTimeout(r, 120));
    assert.equal(groupCommands.length, 1);
    assert.equal(groupCommands[0].cmd, 'off');

    // Trigger onEntityRemoved -> invalidates topology cache so next lookup rebuilds it.
    eventListeners.entityRemoved[0]({ id: '0x0002' });
    assert.deepEqual(ext._getGroupMembers('office_lights'), ['desk_1', 'desk_2']);
    assert.equal(groupsIteratorCalls, 2, 'onEntityRemoved must invalidate topology cache');

    // Trigger onDeviceLeave -> invalidates topology cache so next lookup rebuilds it.
    eventListeners.deviceLeave[0]({ ieeeAddr: '0x0002' });
    assert.deepEqual(ext._getGroupMembers('office_lights'), ['desk_1', 'desk_2']);
    assert.equal(groupsIteratorCalls, 3, 'onDeviceLeave must invalidate topology cache');

    await ext.stop();
    assert.equal(removeListenersOwner, ext);
    assert.equal(logMessages.info.length, 2, 'stop() should log through resolved v2 logger');
    assert.match(logMessages.info[1], /stopped/);
});

test('class-instance Logger prototype methods using this work via 10-arg Z2M v2.x constructor', async () => {
    class ClassLogger {
        constructor(prefix) {
            this.prefix = prefix;
            this.entries = { debug: [], info: [], warn: [], error: [] };
        }
        debug(msg) {
            this.entries.debug.push(`${this.prefix} ${msg}`);
        }
        info(msg) {
            this.entries.info.push(`${this.prefix} ${msg}`);
        }
        warn(msg) {
            this.entries.warn.push(`${this.prefix} ${msg}`);
        }
        error(msg) {
            this.entries.error.push(`${this.prefix} ${msg}`);
        }
    }

    const classLogger = new ClassLogger('[z2m-v2]');
    const deviceStates = new Map([
        ['desk_1', 1],
        ['desk_2', 1],
    ]);
    let failGroupcast = false;

    const makeDevice = (name, ieeeAddr) => ({
        name,
        ieeeAddr,
        endpoint: () => ({
            async command(_cluster, cmd) {
                deviceStates.set(name, cmd === 'on' ? 1 : 0);
            },
            async read() {
                return { onOff: deviceStates.get(name) };
            },
        }),
    });
    const devices = new Map([
        ['desk_1', makeDevice('desk_1', '0x0001')],
        ['desk_2', makeDevice('desk_2', '0x0002')],
    ]);
    const officeGroup = {
        name: 'office_lights',
        isGroup: () => true,
        zh: {
            members: [
                { deviceIeeeAddress: '0x0001', name: 'desk_1' },
                { deviceIeeeAddress: '0x0002', name: 'desk_2' },
            ],
            async command(_cluster, cmd) {
                if (failGroupcast) throw new Error('RADIO_BUSY');
                for (const key of deviceStates.keys()) {
                    deviceStates.set(key, cmd === 'on' ? 1 : 0);
                }
            },
        },
    };
    const zigbee = {
        resolveEntity(id) {
            if (id === 'office_lights') return officeGroup;
            return devices.get(id) ?? [...devices.values()].find((d) => d.ieeeAddr === id) ?? null;
        },
        groupsIterator: () => [officeGroup],
    };
    const eventBus = { emitMQTTMessage() {} };
    const settings = {
        get: () => ({
            mqtt: { base_topic: 'zigbee2mqtt' },
            storm_shaper: { coalesceWindowMs: 15, verifyDelayMs: 20, staggerMs: 5, retryDelayMs: 15 },
        }),
    };

    const ext = new StormShaperExtension(
        zigbee,
        null,
        null,
        null,
        eventBus,
        () => {},
        () => {},
        () => {},
        settings,
        classLogger,
    );

    await ext.start();
    eventBus.emitMQTTMessage({ topic: 'zigbee2mqtt/desk_1/set', message: '{"state":"OFF"}' });
    eventBus.emitMQTTMessage({ topic: 'zigbee2mqtt/desk_2/set', message: '{"state":"OFF"}' });
    await new Promise((r) => setTimeout(r, 80));

    assert.equal(classLogger.entries.info.length, 1, 'start() info must preserve Logger `this`');
    assert.match(classLogger.entries.info[0], /^\[z2m-v2\] StormShaper extension started/);
    assert.equal(classLogger.entries.debug.length >= 1, true, 'StormShaperCore debug must invoke prototype method with `this`');
    assert.match(classLogger.entries.debug[0], /^\[z2m-v2\] StormShaper: groupcast OFF/);

    // Also exercise core.logger.warn on groupcast failure
    failGroupcast = true;
    eventBus.emitMQTTMessage({ topic: 'zigbee2mqtt/desk_1/set', message: '{"state":"ON"}' });
    eventBus.emitMQTTMessage({ topic: 'zigbee2mqtt/desk_2/set', message: '{"state":"ON"}' });
    await new Promise((r) => setTimeout(r, 80));
    assert.equal(classLogger.entries.warn.length >= 1, true, 'StormShaperCore warn must invoke prototype method with `this`');
    assert.match(classLogger.entries.warn[0], /^\[z2m-v2\] StormShaper: groupcast ON -> group "office_lights" failed/);

    await ext.stop();
    assert.equal(classLogger.entries.info.length >= 2, true);
});

test('slow sendGroupcast (> coalesceWindowMs) serializes _flushBatch and prevents opposite-polarity clobbering', async () => {
    const clock = new FakeClock();
    const radioState = new Map([
        ['a1', 'OFF'],
        ['a2', 'OFF'],
        ['b1', 'OFF'],
        ['b2', 'OFF'],
        ['c1', 'ON'],
    ]);
    const groupcasts = [];
    const unicasts = [];
    let resolveGroupA;

    const core = new StormShaperCore(
        {
            sendGroupcast(groupId, targetState) {
                groupcasts.push({ at: clock.now, groupId, targetState });
                if (groupId === 'group_a') {
                    return new Promise((resolve) => {
                        resolveGroupA = () => {
                            radioState.set('a1', targetState);
                            radioState.set('a2', targetState);
                            resolve();
                        };
                    });
                }
                if (groupId === 'group_b') {
                    for (const id of ['b1', 'b2', 'c1']) {
                        radioState.set(id, targetState);
                    }
                }
                return Promise.resolve();
            },
            async sendUnicast(deviceId, targetState) {
                unicasts.push({ at: clock.now, deviceId, targetState });
                radioState.set(deviceId, targetState);
            },
            async readState(deviceId) {
                return radioState.get(deviceId);
            },
            getGroupMembers(groupId) {
                if (groupId === 'group_a') return ['a1', 'a2'];
                if (groupId === 'group_b') return ['b1', 'b2', 'c1'];
                return [];
            },
        },
        {
            coalesceWindowMs: 100,
            verifyDelayMs: 200,
            staggerMs: 25,
            retryDelayMs: 150,
            maxRetries: 2,
            requireFullGroupMatch: false,
        },
        clock,
    );

    // Batch #1: group_a (a1, a2 -> ON) and group_b (b1, b2 -> ON).
    core.enqueue('a1', 'ON', ['group_a']);
    core.enqueue('a2', 'ON', ['group_a']);
    core.enqueue('b1', 'ON', ['group_b']);
    core.enqueue('b2', 'ON', ['group_b']);

    // Flush #1 begins at t=100ms; group_a is slow and stays in-flight past another coalesceWindowMs.
    await clock.advance(100);
    assert.deepEqual(groupcasts, [{ at: 100, groupId: 'group_a', targetState: 'ON' }]);
    assert.equal(typeof resolveGroupA, 'function');

    // At t=120ms, opposite-polarity c1 OFF arrives for group_b.
    await clock.advance(20);
    core.enqueue('c1', 'OFF', ['group_b']);

    // Advance past t=220ms so the second coalesce timer fires WHILE Flush #1 is still awaiting group_a.
    await clock.advance(150);
    assert.equal(unicasts.length, 0, 'Flush #2 must be serialized behind active Flush #1');
    assert.equal(core._pendingBatch.has('c1'), true, 'c1 OFF must remain in _pendingBatch for Flush #1 conflict guard');

    // Now slow group_a completes at t=270ms.
    resolveGroupA();
    await clock.flushMicrotasks(20);

    // Flush #1 must see c1 OFF in _pendingBatch, refuse to groupcast group_b, fall back b1/b2 to ON unicasts,
    // and then Flush #1's finally must immediately drain Flush #2 (c1 OFF direct unicast).
    assert.deepEqual(
        groupcasts,
        [{ at: 100, groupId: 'group_a', targetState: 'ON' }],
        'group_b must NOT groupcast ON while c1 OFF is pending',
    );
    assert.deepEqual(
        unicasts,
        [
            { at: 270, deviceId: 'b1', targetState: 'ON' },
            { at: 270, deviceId: 'b2', targetState: 'ON' },
            { at: 270, deviceId: 'c1', targetState: 'OFF' },
        ],
        'b1 and b2 must fall back to ON unicasts, followed immediately by serialized c1 OFF unicast',
    );
    assert.equal(radioState.get('a1'), 'ON');
    assert.equal(radioState.get('a2'), 'ON');
    assert.equal(radioState.get('b1'), 'ON');
    assert.equal(radioState.get('b2'), 'ON');
    assert.equal(radioState.get('c1'), 'OFF', 'c1 must never be clobbered to ON');

    await clock.advance(1000);
    assert.equal(clock.pendingCount, 0);
    assert.equal(core._epochs.size, 0);
});

test('onEntityRemoved, onDeviceLeave, onEntityRenamed, and onDeviceRemoved cancel pending verifications', async () => {
    const unicasts = [];
    const listeners = {
        entityRemoved: [],
        deviceLeave: [],
        entityRenamed: [],
        deviceRemoved: [],
    };
    const deviceStates = new Map([
        ['desk_1', 1],
        ['desk_2', 1],
        ['desk_3', 1],
        ['desk_4', 1],
    ]);

    const makeDevice = (name, ieeeAddr) => ({
        name,
        ieeeAddr,
        endpoint: () => ({
            async command(_cluster, cmd) {
                unicasts.push({ name, cmd });
                deviceStates.set(name, cmd === 'on' ? 1 : 0);
            },
            async read() {
                return { onOff: deviceStates.get(name) };
            },
        }),
    });
    const devices = new Map([
        ['desk_1', makeDevice('desk_1', '0x0001')],
        ['desk_2', makeDevice('desk_2', '0x0002')],
        ['desk_3', makeDevice('desk_3', '0x0003')],
        ['desk_4', makeDevice('desk_4', '0x0004')],
    ]);
    const officeGroup = {
        name: 'office_lights',
        isGroup: () => true,
        zh: {
            members: [
                { deviceIeeeAddress: '0x0001', name: 'desk_1' },
                { deviceIeeeAddress: '0x0002', name: 'desk_2' },
                { deviceIeeeAddress: '0x0003', name: 'desk_3' },
                { deviceIeeeAddress: '0x0004', name: 'desk_4' },
            ],
            async command() {
                // All 4 drop groupcast (stay ON) so verifications would otherwise send corrective unicasts.
            },
        },
    };
    const zigbee = {
        resolveEntity(id) {
            if (id === 'office_lights') return officeGroup;
            return devices.get(id) ?? [...devices.values()].find((d) => d.ieeeAddr === id) ?? null;
        },
        groupsIterator: () => [officeGroup],
    };
    const eventBus = {
        emitMQTTMessage() {},
        onEntityRemoved(_owner, cb) {
            listeners.entityRemoved.push(cb);
        },
        onDeviceLeave(_owner, cb) {
            listeners.deviceLeave.push(cb);
        },
        onEntityRenamed(_owner, cb) {
            listeners.entityRenamed.push(cb);
        },
        onDeviceRemoved(_owner, cb) {
            listeners.deviceRemoved.push(cb);
        },
        removeListeners() {
            for (const list of Object.values(listeners)) list.length = 0;
        },
    };
    const settings = {
        get: () => ({
            mqtt: { base_topic: 'zigbee2mqtt' },
            storm_shaper: { coalesceWindowMs: 15, verifyDelayMs: 80, staggerMs: 10, retryDelayMs: 20 },
        }),
    };

    const ext = new StormShaperExtension(zigbee, null, null, null, eventBus, settings, {
        debug() {},
        info() {},
        warn() {},
        error() {},
    });
    await ext.start();

    for (const name of ['desk_1', 'desk_2', 'desk_3', 'desk_4']) {
        eventBus.emitMQTTMessage({ topic: `zigbee2mqtt/${name}/set`, message: '{"state":"OFF"}' });
    }
    await new Promise((r) => setTimeout(r, 35));
    assert.equal(ext.core.getPendingVerificationCount(), 4);

    // Cancel each device's pending verification via the 4 lifecycle events.
    listeners.entityRemoved[0]({ entity: { name: 'desk_1' } });
    assert.equal(ext.core.getPendingVerificationCount(), 3, 'onEntityRemoved must cancel desk_1 verification');

    listeners.deviceLeave[0]({ ieeeAddr: '0x0002', name: 'desk_2' });
    assert.equal(ext.core.getPendingVerificationCount(), 2, 'onDeviceLeave must cancel desk_2 verification');

    listeners.entityRenamed[0]({ from: 'desk_3', to: 'desk_3_renamed' });
    assert.equal(ext.core.getPendingVerificationCount(), 1, 'onEntityRenamed must cancel desk_3 verification');

    listeners.deviceRemoved[0]({ name: 'desk_4' });
    assert.equal(ext.core.getPendingVerificationCount(), 0, 'onDeviceRemoved must cancel desk_4 verification');

    await new Promise((r) => setTimeout(r, 140));
    assert.equal(unicasts.length, 0, 'no stale corrective unicasts may fire for removed/left/renamed devices');
    assert.equal(ext.core.getStats().verificationsCancelled, 4);

    await ext.stop();
});

test('direct group command via numeric group ID hits topology cache, supersedes member verifications, and uncached _getGroupMembers deduplicates', async () => {
    const publishCalls = [];
    const unicasts = [];
    let groupsIteratorCalls = 0;
    const resolveCalls = [];
    const deviceStates = new Map([
        ['desk_1', 1],
        ['desk_2', 1],
    ]);

    const makeDevice = (name, ieeeAddr) => ({
        name,
        ieeeAddr,
        endpoint: () => ({
            async command(_cluster, cmd) {
                unicasts.push({ name, cmd });
                deviceStates.set(name, cmd === 'on' ? 1 : 0);
            },
            async read() {
                return { onOff: deviceStates.get(name) };
            },
        }),
    });
    const devices = new Map([
        ['desk_1', makeDevice('desk_1', '0x0001')],
        ['desk_2', makeDevice('desk_2', '0x0002')],
    ]);
    const officeGroup = {
        name: 'office_lights',
        isGroup: () => true,
        zh: {
            members: [
                { deviceIeeeAddress: '0x0001', name: 'desk_1' },
                { deviceIeeeAddress: '0x0001', name: 'desk_1' }, // duplicate multi-endpoint entry
                { deviceIeeeAddress: '0x0002', name: 'desk_2' },
            ],
            async command() {
                // Simulate dropped groupcast so pending verifications remain armed
            },
        },
    };
    const zigbee = {
        resolveEntity(id) {
            resolveCalls.push(id);
            if (id === 'office_lights' || id === '1') return officeGroup;
            return devices.get(id) ?? [...devices.values()].find((d) => d.ieeeAddr === id) ?? null;
        },
        groupsIterator() {
            groupsIteratorCalls += 1;
            return [officeGroup];
        },
    };
    const eventBus = {
        emitMQTTMessage(data) {
            publishCalls.push(data);
        },
    };
    const settings = {
        get: () => ({
            mqtt: { base_topic: 'zigbee2mqtt' },
            storm_shaper: { coalesceWindowMs: 15, verifyDelayMs: 80, staggerMs: 10, groupCacheTtlMs: 5000 },
        }),
    };

    const ext = new StormShaperExtension(zigbee, null, null, null, eventBus, settings, {
        debug() {},
        info() {},
        warn() {},
        error() {},
    });
    await ext.start();

    eventBus.emitMQTTMessage({ topic: 'zigbee2mqtt/desk_1/set', message: '{"state":"OFF"}' });
    eventBus.emitMQTTMessage({ topic: 'zigbee2mqtt/desk_2/set', message: '{"state":"OFF"}' });
    assert.equal(groupsIteratorCalls, 1);

    await new Promise((r) => setTimeout(r, 35));
    assert.equal(ext.core.getPendingVerificationCount(), 2);

    const resolveCountBeforeGroupCmd = resolveCalls.length;
    const numericGroupMsg = { topic: 'zigbee2mqtt/1/set', message: '{"state":"ON"}' };
    eventBus.emitMQTTMessage(numericGroupMsg);

    assert.equal(publishCalls.length, 1, 'direct numeric group command must pass through to Z2M Publish');
    assert.deepEqual(publishCalls[0], numericGroupMsg);
    assert.equal(groupsIteratorCalls, 1, 'numeric group ID lookup must hit populated topology cache');
    assert.deepEqual(
        resolveCalls.slice(resolveCountBeforeGroupCmd),
        ['1'],
        '_getGroupMembers must hit cache via entity.name without extra resolveEntity fallback calls',
    );
    assert.equal(ext.core.getPendingVerificationCount(), 0, 'all member verifications must be superseded');
    assert.equal(ext.core.getStats().superseded, 2);

    await new Promise((r) => setTimeout(r, 120));
    assert.equal(unicasts.length, 0, 'no stale corrective unicasts after direct numeric group command');
    await ext.stop();

    // Uncached _getGroupMembers must also deduplicate multi-endpoint members.
    const uncachedExt = new StormShaperExtension(
        zigbee,
        null,
        null,
        null,
        { emitMQTTMessage() {} },
        { get: () => ({ mqtt: { base_topic: 'zigbee2mqtt' }, storm_shaper: { groupCacheTtlMs: 0 } }) },
        { debug() {}, info() {}, warn() {}, error() {} },
    );
    assert.deepEqual(uncachedExt._getGroupMembers('1'), ['desk_1', 'desk_2']);
});


test('DEFAULT_CONFIG.requireFullGroupMatch is true and partial-group burst falls back to unicasts without clobbering uncommanded members', async () => {
    assert.equal(DEFAULT_CONFIG.requireFullGroupMatch, true);

    const clock = new FakeClock();
    const radioState = new Map([
        ['bulb_01', 'ON'],
        ['bulb_02', 'ON'],
        ['bulb_03', 'ON'], // uncommanded member of the same group
    ]);
    const groupcasts = [];
    const unicasts = [];

    const core = new StormShaperCore(
        {
            async sendGroupcast(groupId, targetState) {
                groupcasts.push({ groupId, targetState });
                for (const id of radioState.keys()) radioState.set(id, targetState);
            },
            async sendUnicast(deviceId, targetState) {
                unicasts.push({ deviceId, targetState });
                radioState.set(deviceId, targetState);
            },
            async readState(deviceId) {
                return radioState.get(deviceId);
            },
            getGroupMembers: () => ['bulb_01', 'bulb_02', 'bulb_03'],
        },
        { coalesceWindowMs: 100 },
        clock,
    );

    assert.equal(core.config.requireFullGroupMatch, true);

    // Command only 2 of 3 members in the group.
    core.enqueue('bulb_01', 'OFF', ['living_room']);
    core.enqueue('bulb_02', 'OFF', ['living_room']);

    await clock.advance(100);

    assert.equal(groupcasts.length, 0, 'partial-group burst must NOT fire a groupcast under default config');
    assert.deepEqual(unicasts, [
        { deviceId: 'bulb_01', targetState: 'OFF' },
        { deviceId: 'bulb_02', targetState: 'OFF' },
    ]);
    assert.equal(radioState.get('bulb_01'), 'OFF');
    assert.equal(radioState.get('bulb_02'), 'OFF');
    assert.equal(radioState.get('bulb_03'), 'ON', 'uncommanded member bulb_03 must NEVER be toggled');
    assert.equal(clock.pendingCount, 0);
});

test('StormShaperExtension invokes publishEntityState after groupcast, unicast fallback, and corrective unicast heal (and fails open on error)', async () => {
    // 1. Groupcast + corrective unicast heal + unicast fallback
    {
        const published = [];
        const deviceStates = new Map([
            ['desk_1', 1],
            ['desk_2', 1],
            ['desk_3', 1],
        ]);
        const makeDevice = (name, ieeeAddr) => ({
            name,
            ieeeAddr,
            isDevice: () => true,
            endpoint: () => ({
                supportsInputCluster: (c) => c === 'genOnOff',
                async command(_cluster, cmd) {
                    deviceStates.set(name, cmd === 'on' ? 1 : 0);
                },
                async read() {
                    return { onOff: deviceStates.get(name) };
                },
            }),
        });
        const devices = new Map([
            ['desk_1', makeDevice('desk_1', '0x0001')],
            ['desk_2', makeDevice('desk_2', '0x0002')],
            ['desk_3', makeDevice('desk_3', '0x0003')],
        ]);
        const officeGroup = {
            name: 'office_lights',
            isGroup: () => true,
            zh: {
                members: [
                    { deviceIeeeAddress: '0x0001', name: 'desk_1' },
                    { deviceIeeeAddress: '0x0002', name: 'desk_2' },
                    { deviceIeeeAddress: '0x0003', name: 'desk_3' },
                ],
                async command(_cluster, cmd) {
                    // desk_2 drops the groupcast (stays ON) and must be healed by corrective unicast.
                    deviceStates.set('desk_1', cmd === 'on' ? 1 : 0);
                    deviceStates.set('desk_3', cmd === 'on' ? 1 : 0);
                },
            },
        };
        const zigbee = {
            resolveEntity(id) {
                if (id === 'office_lights') return officeGroup;
                return devices.get(id) ?? [...devices.values()].find((d) => d.ieeeAddr === id) ?? null;
            },
            groupsIterator: () => [officeGroup],
        };
        const eventBus = { emitMQTTMessage() {} };
        const publishEntityState = async (entity, payload) => {
            assert.equal(
                typeof entity === 'object' && entity !== null && typeof entity.isDevice === 'function',
                true,
                'publishEntityState must receive a resolved Z2M Device entity object',
            );
            published.push({ entity, payload });
        };
        const settings = {
            get: () => ({
                mqtt: { base_topic: 'zigbee2mqtt' },
                storm_shaper: { coalesceWindowMs: 15, verifyDelayMs: 25, staggerMs: 5, retryDelayMs: 20 },
            }),
        };

        const ext = new StormShaperExtension(
            zigbee,
            null,
            null,
            publishEntityState,
            eventBus,
            settings,
            { debug() {}, info() {}, warn() {}, error() {} },
        );
        await ext.start();

        // Full-group burst -> groupcast + corrective unicast heal for desk_2
        eventBus.emitMQTTMessage({ topic: 'zigbee2mqtt/desk_1/set', message: '{"state":"OFF"}' });
        eventBus.emitMQTTMessage({ topic: 'zigbee2mqtt/desk_2/set', message: '{"state":"OFF"}' });
        eventBus.emitMQTTMessage({ topic: 'zigbee2mqtt/desk_3/set', message: '{"state":"OFF"}' });

        await new Promise((r) => setTimeout(r, 140));

        assert.equal(ext.core.getStats().groupcastsSent, 1);
        assert.equal(ext.core.getStats().correctiveUnicastsSent, 1);
        assert.equal(ext.core.getStats().healed, 1);

        const desk1Off = published.filter((p) => p.entity.name === 'desk_1' && p.payload.state === 'OFF');
        const desk2Off = published.filter((p) => p.entity.name === 'desk_2' && p.payload.state === 'OFF');
        const desk3Off = published.filter((p) => p.entity.name === 'desk_3' && p.payload.state === 'OFF');
        assert.equal(desk1Off.length >= 1, true, 'desk_1 state must be published after groupcast');
        assert.equal(desk3Off.length >= 1, true, 'desk_3 state must be published after groupcast');
        assert.equal(
            desk2Off.length >= 2,
            true,
            'desk_2 state must be published after groupcast and after corrective unicast/heal',
        );

        // Partial-group burst (1 of 3) -> unicast fallback dispatch publishes state
        published.length = 0;
        eventBus.emitMQTTMessage({ topic: 'zigbee2mqtt/desk_1/set', message: '{"state":"ON"}' });
        await new Promise((r) => setTimeout(r, 60));

        assert.equal(published.length, 1);
        assert.equal(published[0].entity.name, 'desk_1');
        assert.equal(published[0].entity, devices.get('desk_1'));
        assert.deepEqual(published[0].payload, { state: 'ON' });
        await ext.stop();
    }

    // 2. publishEntityState throwing/rejecting fails open without breaking groupcast or healing
    {
        const warnings = [];
        const deviceStates = new Map([
            ['desk_1', 1],
            ['desk_2', 1],
        ]);
        const makeDevice = (name, ieeeAddr) => ({
            name,
            ieeeAddr,
            isDevice: () => true,
            endpoint: () => ({
                async command(_cluster, cmd) {
                    deviceStates.set(name, cmd === 'on' ? 1 : 0);
                },
                async read() {
                    return { onOff: deviceStates.get(name) };
                },
            }),
        });
        const devices = new Map([
            ['desk_1', makeDevice('desk_1', '0x0001')],
            ['desk_2', makeDevice('desk_2', '0x0002')],
        ]);
        const officeGroup = {
            name: 'office_lights',
            isGroup: () => true,
            zh: {
                members: [
                    { deviceIeeeAddress: '0x0001', name: 'desk_1' },
                    { deviceIeeeAddress: '0x0002', name: 'desk_2' },
                ],
                async command() {
                    // desk_1 succeeds, desk_2 drops groupcast
                    deviceStates.set('desk_1', 0);
                },
            },
        };
        const zigbee = {
            resolveEntity(id) {
                if (id === 'office_lights') return officeGroup;
                return devices.get(id) ?? [...devices.values()].find((d) => d.ieeeAddr === id) ?? null;
            },
            groupsIterator: () => [officeGroup],
        };
        const eventBus = { emitMQTTMessage() {} };
        const throwingPublish = async (entity) => {
            assert.equal(
                typeof entity === 'object' && entity !== null && typeof entity.isDevice === 'function',
                true,
                'publishEntityState must receive a resolved Z2M Device entity object',
            );
            throw new Error('MQTT_DISCONNECTED');
        };
        const settings = {
            get: () => ({
                mqtt: { base_topic: 'zigbee2mqtt' },
                storm_shaper: { coalesceWindowMs: 15, verifyDelayMs: 25, staggerMs: 5, retryDelayMs: 20 },
            }),
        };

        const ext = new StormShaperExtension(
            zigbee,
            null,
            null,
            throwingPublish,
            eventBus,
            settings,
            {
                debug() {},
                info() {},
                warn(msg) {
                    warnings.push(msg);
                },
                error() {},
            },
        );
        await ext.start();

        eventBus.emitMQTTMessage({ topic: 'zigbee2mqtt/desk_1/set', message: '{"state":"OFF"}' });
        eventBus.emitMQTTMessage({ topic: 'zigbee2mqtt/desk_2/set', message: '{"state":"OFF"}' });

        await new Promise((r) => setTimeout(r, 140));

        assert.equal(ext.core.getStats().groupcastsSent, 1, 'throwing publishEntityState must not abort groupcast');
        assert.equal(ext.core.getStats().healed, 1, 'throwing publishEntityState must not prevent corrective heal');
        assert.equal(deviceStates.get('desk_2'), 0);
        assert.equal(warnings.some((w) => w.includes('publishEntityState') && w.includes('MQTT_DISCONNECTED')), true);
        await ext.stop();
    }
});

test('missing entity.endpoint() or non-genOnOff device passes through cleanly to Z2M Publish without throwing', async () => {
    const publishCalls = [];
    const errors = [];
    const groupCommands = [];

    const missingEndpointDev = {
        name: 'broken_dev',
        ieeeAddr: '0x0010',
        endpoint: () => undefined,
    };
    const nonOnOffDev = {
        name: 'curtain_motor',
        ieeeAddr: '0x0011',
        endpoint: () => ({
            supportsInputCluster: (cluster) => cluster === 'closuresWindowCovering',
            async command() {},
            async read() {
                return {};
            },
        }),
    };
    const normalLight = {
        name: 'good_light',
        ieeeAddr: '0x0012',
        endpoint: () => ({
            supportsInputCluster: (cluster) => cluster === 'genOnOff',
            async command() {},
            async read() {
                return { onOff: 0 };
            },
        }),
    };

    const devices = new Map([
        ['broken_dev', missingEndpointDev],
        ['curtain_motor', nonOnOffDev],
        ['good_light', normalLight],
    ]);

    const mixedGroup = {
        name: 'mixed_group',
        isGroup: () => true,
        zh: {
            members: [
                { deviceIeeeAddress: '0x0010', name: 'broken_dev' },
                { deviceIeeeAddress: '0x0011', name: 'curtain_motor' },
                { deviceIeeeAddress: '0x0012', name: 'good_light' },
            ],
            async command(cluster, cmd) {
                groupCommands.push({ cluster, cmd });
            },
        },
    };

    const zigbee = {
        resolveEntity(id) {
            if (id === 'mixed_group') return mixedGroup;
            return devices.get(id) ?? [...devices.values()].find((d) => d.ieeeAddr === id) ?? null;
        },
        groupsIterator: () => [mixedGroup],
    };

    const eventBus = {
        emitMQTTMessage(data) {
            publishCalls.push(data);
        },
    };

    const settings = {
        get: () => ({
            mqtt: { base_topic: 'zigbee2mqtt' },
            storm_shaper: { coalesceWindowMs: 15, verifyDelayMs: 25, staggerMs: 5 },
        }),
    };

    const ext = new StormShaperExtension(zigbee, null, null, null, eventBus, settings, {
        debug() {},
        info() {},
        warn() {},
        error(msg) {
            errors.push(msg);
        },
    });
    await ext.start();

    const brokenMsg = { topic: 'zigbee2mqtt/broken_dev/set', message: '{"state":"OFF"}' };
    const curtainMsg = { topic: 'zigbee2mqtt/curtain_motor/set', message: '{"state":"OFF"}' };
    const goodMsg = { topic: 'zigbee2mqtt/good_light/set', message: '{"state":"OFF"}' };

    eventBus.emitMQTTMessage(brokenMsg);
    eventBus.emitMQTTMessage(curtainMsg);
    eventBus.emitMQTTMessage(goodMsg);

    assert.equal(errors.length, 0, 'missing endpoint or non-genOnOff device must not throw');
    assert.deepEqual(
        publishCalls,
        [brokenMsg, curtainMsg],
        'missing endpoint and non-genOnOff devices must pass through cleanly to Z2M Publish',
    );
    assert.equal(ext.core.getStats().enqueued, 1, 'only genOnOff-capable good_light should be enqueued');

    // Direct _resolveOnOffEndpoint must throw a clear error (not return undefined) for invalid devices
    assert.throws(() => ext._resolveOnOffEndpoint('broken_dev'), /No genOnOff endpoint found/);
    assert.throws(() => ext._resolveOnOffEndpoint('curtain_motor'), /No genOnOff endpoint found/);

    await new Promise((r) => setTimeout(r, 60));
    assert.equal(groupCommands.length, 0, 'partial group with skipped devices must not groupcast');
    await ext.stop();
});

test('passive attributeReport/readResponse via onDeviceMessage cancels pending verifications and _sendUnicast sets disableDefaultResponse', async () => {
    const deviceMessageListeners = [];
    const unicastCalls = [];
    const readCalls = [];
    const deviceStates = new Map([
        ['lamp_1', 1],
        ['lamp_2', 1],
        ['lamp_3', 1],
    ]);

    const makeDevice = (name, ieeeAddr) => ({
        name,
        ieeeAddr,
        endpoint: () => ({
            supportsInputCluster: (c) => c === 'genOnOff',
            async command(cluster, cmd, payload, options) {
                unicastCalls.push({ name, cluster, cmd, payload, options });
                deviceStates.set(name, cmd === 'on' ? 1 : 0);
            },
            async read(cluster, attrs) {
                readCalls.push({ name, cluster, attrs });
                return { onOff: deviceStates.get(name) };
            },
        }),
    });

    const devices = new Map([
        ['lamp_1', makeDevice('lamp_1', '0x0101')],
        ['lamp_2', makeDevice('lamp_2', '0x0102')],
        ['lamp_3', makeDevice('lamp_3', '0x0103')],
    ]);

    const roomGroup = {
        name: 'study_lights',
        isGroup: () => true,
        zh: {
            members: [
                { deviceIeeeAddress: '0x0101', name: 'lamp_1' },
                { deviceIeeeAddress: '0x0102', name: 'lamp_2' },
                { deviceIeeeAddress: '0x0103', name: 'lamp_3' },
            ],
            async command() {
                // lamp_1 & lamp_2 turn OFF; lamp_3 drops the groupcast and stays ON.
                deviceStates.set('lamp_1', 0);
                deviceStates.set('lamp_2', 0);
            },
        },
    };

    const zigbee = {
        resolveEntity(id) {
            if (id === 'study_lights') return roomGroup;
            if (devices.has(id)) return devices.get(id);
            for (const dev of devices.values()) {
                if (dev.ieeeAddr === id) return dev;
            }
            return null;
        },
        groupsIterator: () => [roomGroup],
    };

    const eventBus = {
        emitMQTTMessage() {},
        onDeviceMessage(_owner, cb) {
            deviceMessageListeners.push(cb);
        },
        removeListeners() {
            deviceMessageListeners.length = 0;
        },
    };

    const settings = {
        get: () => ({
            mqtt: { base_topic: 'zigbee2mqtt' },
            storm_shaper: { coalesceWindowMs: 20, verifyDelayMs: 120, staggerMs: 15, retryDelayMs: 30 },
        }),
    };

    const ext = new StormShaperExtension(zigbee, null, null, null, eventBus, settings, {
        debug() {},
        info() {},
        warn() {},
        error() {},
    });

    await ext.start();
    assert.equal(deviceMessageListeners.length, 1, 'must subscribe to eventBus.onDeviceMessage');

    // Trigger full-group OFF burst.
    for (const name of ['lamp_1', 'lamp_2', 'lamp_3']) {
        eventBus.emitMQTTMessage({ topic: `zigbee2mqtt/${name}/set`, message: '{"state":"OFF"}' });
    }

    // Wait for groupcast to fire (20ms coalesce), before verifyDelayMs (120ms).
    await new Promise((r) => setTimeout(r, 50));
    assert.equal(ext.core.getPendingVerificationCount(), 3);

    // Passive reports arrive for lamp_1 (attributeReport) and lamp_2 (readResponse by ieeeAddr).
    // Also send a mismatched report for lamp_3 (onOff: 1) and a non-genOnOff report (must be ignored).
    deviceMessageListeners[0]({
        type: 'attributeReport',
        cluster: 'genOnOff',
        device: { name: 'lamp_1' },
        data: { onOff: 0 },
    });
    deviceMessageListeners[0]({
        type: 'readResponse',
        cluster: 'genOnOff',
        device: { ieeeAddr: '0x0102' },
        data: { onOff: 0 },
    });
    deviceMessageListeners[0]({
        type: 'attributeReport',
        cluster: 'genOnOff',
        device: { name: 'lamp_3' },
        data: { onOff: 1 },
    });
    deviceMessageListeners[0]({
        type: 'attributeReport',
        cluster: 'genLevelCtrl',
        device: { name: 'lamp_3' },
        data: { onOff: 0 },
    });

    assert.equal(ext.core.getPendingVerificationCount(), 1, 'lamp_1 & lamp_2 verifications must be cancelled passively');

    // Wait for lamp_3 verification + corrective unicast + follow-up read.
    await new Promise((r) => setTimeout(r, 220));

    // Only lamp_3 should ever have been actively read!
    assert.equal(
        readCalls.every((r) => r.name === 'lamp_3'),
        true,
        'passively confirmed lamp_1 & lamp_2 must not generate active readState polls',
    );
    assert.equal(unicastCalls.length, 1, 'lamp_3 must receive exactly 1 corrective unicast');
    assert.deepEqual(unicastCalls[0], {
        name: 'lamp_3',
        cluster: 'genOnOff',
        cmd: 'off',
        payload: {},
        options: { disableDefaultResponse: true },
    });
    assert.equal(ext.core.getStats().passiveConfirmations, 2);
    assert.equal(ext.core._epochs.size, 0, 'all epochs must be cleaned up after passive cancel & heal');

    await ext.stop();
});

test('Wave 2/3 defaults, bounded verification/unicast concurrency (no HoL blocking), early-flush, and interGroupcastDelayMs', async () => {
    // 1. Check Wave 2/3 DEFAULT_CONFIG values.
    assert.equal(DEFAULT_CONFIG.verifyDelayMs, 350);
    assert.equal(DEFAULT_CONFIG.staggerMs, 40);
    assert.equal(DEFAULT_CONFIG.maxConcurrentVerifications, 2);
    assert.equal(DEFAULT_CONFIG.maxConcurrentUnicasts, 2);
    assert.equal(DEFAULT_CONFIG.interGroupcastDelayMs, 150);

    // 2. Bounded verification concurrency (maxConcurrentVerifications: 2) + HoL-free uncovered unicasts.
    const clock = new FakeClock();
    const pendingReads = [];
    let inFlightReads = 0;
    let peakReads = 0;
    let resolveSlowUnicast;
    const groupcasts = [];

    const core = new StormShaperCore(
        {
            async sendGroupcast(groupId, targetState) {
                groupcasts.push({ at: clock.now, groupId, targetState });
            },
            sendUnicast(deviceId) {
                if (deviceId === 'offline_solo') {
                    return new Promise((resolve) => {
                        resolveSlowUnicast = resolve;
                    });
                }
                return Promise.resolve();
            },
            readState(deviceId) {
                inFlightReads += 1;
                peakReads = Math.max(peakReads, inFlightReads);
                return new Promise((resolve) => {
                    pendingReads.push({
                        deviceId,
                        finish: () => {
                            inFlightReads -= 1;
                            resolve('OFF');
                        },
                    });
                });
            },
            getGroupMembers(groupId) {
                if (groupId === 'g1') return ['b1', 'b2', 'b3', 'b4'];
                if (groupId === 'g2') return ['c1', 'c2'];
                return ['offline_solo', 'other_member'];
            },
        },
        {
            coalesceWindowMs: 100,
            verifyDelayMs: 350,
            staggerMs: 40,
            maxConcurrentVerifications: 2,
            maxConcurrentUnicasts: 2,
            interGroupcastDelayMs: 150,
        },
        clock,
    );

    // Flush #1: 1 uncovered offline bulb (blocks in sendUnicast) + group g1 (4 bulbs).
    core.enqueue('offline_solo', 'OFF', ['solo_grp']);
    for (const id of ['b1', 'b2', 'b3', 'b4']) core.enqueue(id, 'OFF', ['g1']);

    await clock.advance(100);
    assert.equal(groupcasts.length, 1);
    assert.equal(typeof resolveSlowUnicast, 'function', 'offline_solo unicast should be in-flight');

    // Flush #2 while offline_solo is STILL stuck in sendUnicast: must NOT be HoL-blocked!
    core.enqueue('c1', 'OFF', ['g2']);
    core.enqueue('c2', 'OFF', ['g2']);
    await clock.advance(100);
    assert.equal(groupcasts.length, 2, 'subsequent groupcast must not be HoL-blocked by offline uncovered unicast');

    // Advance past all g1 verification timers (t=450..570ms): concurrency must stay <= 2.
    await clock.advance(500);
    assert.equal(peakReads, 2, 'concurrent verification reads must be capped at maxConcurrentVerifications=2');

    // Drain all pending reads and the slow unicast.
    while (pendingReads.length > 0) {
        pendingReads.shift().finish();
        await clock.flushMicrotasks();
    }
    resolveSlowUnicast();
    await clock.flushMicrotasks();
    assert.equal(core._epochs.size, 0);

    // 3. Early-flush on full group + interGroupcastDelayMs (>1 groupcast in same batch).
    const clock2 = new FakeClock();
    const gc2 = [];
    const core2 = new StormShaperCore(
        {
            async sendGroupcast(groupId, targetState) {
                gc2.push({ at: clock2.now, groupId, targetState });
            },
            async sendUnicast() {},
            async readState() {
                return 'ON';
            },
            getGroupMembers(groupId) {
                if (groupId === 'room_a') return ['a1', 'a2'];
                if (groupId === 'room_b') return ['b1', 'b2'];
                return [];
            },
        },
        {
            coalesceWindowMs: 100,
            earlyFlushOnFullGroup: true,
            interGroupcastDelayMs: 150,
        },
        clock2,
    );

    // Enqueue room_a over 10ms -> early-flushes at t=10ms instead of waiting until t=100ms!
    core2.enqueue('a1', 'ON', ['room_a']);
    await clock2.advance(10);
    core2.enqueue('a2', 'ON', ['room_a']);
    await clock2.advance(0);
    assert.equal(gc2.length, 1);
    assert.deepEqual(gc2[0], { at: 10, groupId: 'room_a', targetState: 'ON' });

    // Enqueue 2 groups synchronously in the same batch -> 2nd groupcast is paced by interGroupcastDelayMs=150!
    gc2.length = 0;
    const clock3 = new FakeClock();
    const core3 = new StormShaperCore(
        {
            async sendGroupcast(groupId, targetState) {
                gc2.push({ at: clock3.now, groupId, targetState });
            },
            async sendUnicast() {},
            async readState() {
                return 'ON';
            },
            getGroupMembers(groupId) {
                if (groupId === 'room_a') return ['a1', 'a2'];
                if (groupId === 'room_b') return ['b1', 'b2'];
                return [];
            },
        },
        { coalesceWindowMs: 100, interGroupcastDelayMs: 150 },
        clock3,
    );
    core3.enqueue('a1', 'ON', ['room_a']);
    core3.enqueue('a2', 'ON', ['room_a']);
    core3.enqueue('b1', 'ON', ['room_b']);
    core3.enqueue('b2', 'ON', ['room_b']);
    await clock3.advance(100);
    assert.equal(gc2.length, 1);
    assert.deepEqual(gc2[0], { at: 100, groupId: 'room_a', targetState: 'ON' });
    await clock3.advance(150);
    assert.equal(gc2.length, 2);
    assert.deepEqual(gc2[1], { at: 250, groupId: 'room_b', targetState: 'ON' });
});

test('Map-backed O(1) verification and unicast queues preserve FIFO order, supersede/cancel semantics, and epoch cleanup', async () => {
    const clock = new FakeClock();
    /** @type {Array<{ deviceId: string, resolve: () => void }>} */
    const pendingUnicasts = [];
    const unicastOrder = [];
    /** @type {Array<{ deviceId: string, resolve: (state: 'ON' | 'OFF') => void }>} */
    const pendingReads = [];
    const readOrder = [];

    const core = new StormShaperCore(
        {
            async sendGroupcast() {},
            sendUnicast(deviceId) {
                unicastOrder.push(deviceId);
                return new Promise((resolve) => {
                    pendingUnicasts.push({ deviceId, resolve });
                });
            },
            readState(deviceId) {
                readOrder.push(deviceId);
                return new Promise((resolve) => {
                    pendingReads.push({ deviceId, resolve });
                });
            },
            getGroupMembers: () => ['v1', 'v2', 'v3', 'v4', 'v5'],
        },
        {
            coalesceWindowMs: 50,
            verifyDelayMs: 100,
            staggerMs: 0,
            maxConcurrentUnicasts: 1,
            maxConcurrentVerifications: 1,
        },
        clock,
    );

    assert.ok(core._verifyQueue instanceof Map, '_verifyQueue must be Map-backed for O(1) ops');
    assert.ok(core._unicastQueue instanceof Map, '_unicastQueue must be Map-backed for O(1) ops');

    // 1. Unicast queue FIFO + middle-of-queue supersede.
    for (const id of ['u1', 'u2', 'u3', 'u4']) {
        core.enqueue(id, 'OFF', []);
    }
    await clock.advance(50);
    assert.deepEqual(unicastOrder, ['u1'], 'only 1 unicast active at a time');
    assert.equal(core._unicastQueue.size, 3, 'u2, u3, u4 waiting in Map queue');

    // Supersede u3 in the middle of the queue; u2 and u4 must still drain in FIFO order.
    core.supersede('u3');
    assert.equal(core._unicastQueue.size, 2);
    assert.equal(core._unicastQueue.has('u3'), false);

    while (pendingUnicasts.length > 0) {
        pendingUnicasts.shift().resolve();
        await clock.flushMicrotasks();
    }
    assert.deepEqual(unicastOrder, ['u1', 'u2', 'u4'], 'unicast queue must drain FIFO skipping superseded u3');

    // 2. Verification queue FIFO + middle-of-queue passive confirmState cancel + supersede.
    for (const id of ['v1', 'v2', 'v3', 'v4', 'v5']) {
        core.enqueue(id, 'OFF', ['g_fifo']);
    }
    await clock.advance(50); // groupcast fires
    await clock.advance(100); // all 5 verification timers fire (staggerMs=0): v1 runs, v2..v5 queued
    assert.deepEqual(readOrder, ['v1']);
    assert.equal(core._verifyQueue.size, 4);
    assert.equal(core.getPendingVerificationCount(), 4);

    // Passive confirmation cancels v3 in O(1); supersede cancels v4 in O(1).
    assert.equal(core.confirmState('v3', 'OFF'), true);
    core.supersede('v4');
    assert.equal(core._verifyQueue.size, 2);
    assert.equal(core._verifyQueue.has('v3'), false);
    assert.equal(core._verifyQueue.has('v4'), false);

    while (pendingReads.length > 0) {
        pendingReads.shift().resolve('OFF');
        await clock.flushMicrotasks();
    }

    assert.deepEqual(readOrder, ['v1', 'v2', 'v5'], 'verify queue must drain FIFO skipping confirmed v3 and superseded v4');
    assert.equal(core.getPendingVerificationCount(), 0);
    assert.equal(core._epochs.size, 0, 'all epochs must clean up after queue drain');
    assert.equal(clock.pendingCount, 0);
});

test('event-driven topology cache uses 5-minute safety TTL and invalidates on group/device lifecycle events', async () => {
    assert.equal(DEFAULT_CONFIG.groupCacheTtlMs, 300000, 'default topology cache safety TTL should be 5 minutes');
    assert.equal(DEFAULT_CONFIG.maxGroupcastVerifications, 64, 'default post-groupcast verification cap should be 64');

    let groupsIteratorCalls = 0;
    const listeners = {
        groupMembersChanged: [],
        groupAdded: [],
        groupRemoved: [],
        entityRenamed: [],
        deviceRemoved: [],
    };

    const dev1 = { name: 'lamp_1', ieeeAddr: '0x1001', endpoint: () => ({ async command() {}, async read() { return { onOff: 0 }; } }) };
    const groupA = {
        name: 'living_room',
        isGroup: () => true,
        zh: { members: [{ deviceIeeeAddress: '0x1001', name: 'lamp_1' }], async command() {} },
    };

    const zigbee = {
        resolveEntity(id) {
            if (id === 'living_room') return groupA;
            if (id === 'lamp_1' || id === '0x1001') return dev1;
            return null;
        },
        groupsIterator() {
            groupsIteratorCalls += 1;
            return [groupA];
        },
    };

    const eventBus = {
        emitMQTTMessage() {},
        onGroupMembersChanged(_owner, cb) { listeners.groupMembersChanged.push(cb); },
        onGroupAdded(_owner, cb) { listeners.groupAdded.push(cb); },
        onGroupRemoved(_owner, cb) { listeners.groupRemoved.push(cb); },
        onEntityRenamed(_owner, cb) { listeners.entityRenamed.push(cb); },
        onDeviceRemoved(_owner, cb) { listeners.deviceRemoved.push(cb); },
        removeListeners() {
            for (const arr of Object.values(listeners)) arr.length = 0;
        },
    };

    const settings = { get: () => ({ mqtt: { base_topic: 'zigbee2mqtt' } }) };
    const ext = new StormShaperExtension(zigbee, null, null, null, eventBus, settings, {
        debug() {}, info() {}, warn() {}, error() {},
    });

    await ext.start();

    // First lookup populates cache; subsequent lookups reuse it without rebuilding.
    assert.deepEqual(ext._getGroupMembers('living_room'), ['lamp_1']);
    assert.deepEqual(ext._getDeviceGroups('lamp_1', dev1), ['living_room']);
    assert.equal(groupsIteratorCalls, 1);

    // Simulate 10 seconds passing (well past old 5s TTL, well under 5-minute safety TTL): cache stays warm.
    ext._topologyCache.builtAt -= 10000;
    assert.deepEqual(ext._getGroupMembers('living_room'), ['lamp_1']);
    assert.equal(groupsIteratorCalls, 1, 'cache must NOT rebuild after 10s under event-driven 5-min TTL');

    // Event-driven invalidations trigger immediate rebuild on next lookup.
    listeners.groupAdded[0]();
    ext._getGroupMembers('living_room');
    assert.equal(groupsIteratorCalls, 2, 'onGroupAdded must invalidate topology cache');

    listeners.groupRemoved[0]();
    ext._getGroupMembers('living_room');
    assert.equal(groupsIteratorCalls, 3, 'onGroupRemoved must invalidate topology cache');

    listeners.entityRenamed[0]({ from: 'lamp_1' });
    ext._getGroupMembers('living_room');
    assert.equal(groupsIteratorCalls, 4, 'onEntityRenamed must invalidate topology cache');

    listeners.deviceRemoved[0]({ name: 'lamp_1' });
    ext._getGroupMembers('living_room');
    assert.equal(groupsIteratorCalls, 5, 'onDeviceRemoved must invalidate topology cache');

    await ext.stop();
});

test('500-device large-group and unicast bursts cap post-groupcast verifications and stay fast', async () => {
    const N = 500;
    const bulbs = Array.from({ length: N }, (_, i) => `bulb_${String(i + 1).padStart(3, '0')}`);

    // Part A: 500-device single groupcast -> 1 groupcast, verification burst capped at 64, bounded concurrency.
    const clockA = new FakeClock();
    const groupcastsA = [];
    let readsStarted = 0;
    let activeReads = 0;
    let peakReads = 0;

    const coreA = new StormShaperCore(
        {
            async sendGroupcast(groupId, targetState) {
                groupcastsA.push({ groupId, targetState });
            },
            async sendUnicast() {},
            async readState() {
                readsStarted += 1;
                activeReads += 1;
                if (activeReads > peakReads) peakReads = activeReads;
                await Promise.resolve();
                activeReads -= 1;
                return 'OFF';
            },
            getGroupMembers: () => bulbs,
        },
        {
            coalesceWindowMs: 100,
            verifyDelayMs: 350,
            staggerMs: 40,
            maxConcurrentVerifications: 2,
            maxGroupcastVerifications: 64,
        },
        clockA,
    );

    const t0 = performance.now();
    for (const id of bulbs) {
        coreA.enqueue(id, 'OFF', ['mega_group']);
    }
    await clockA.advance(100);
    assert.equal(groupcastsA.length, 1, '500-bulb burst must coalesce into 1 groupcast');
    assert.equal(
        coreA.getPendingVerificationCount(),
        64,
        'post-groupcast verification burst must be capped at maxGroupcastVerifications=64',
    );
    assert.equal(coreA.getStats().verificationsCapped, N - 64);

    // Drain all 64 staggered verifications (350ms + 63*40ms = 2870ms).
    await clockA.advance(5000);
    const elapsedGroupMs = performance.now() - t0;

    assert.equal(readsStarted, 64, 'only the 64 capped verifications should execute');
    assert.ok(peakReads <= 2, `peak concurrent reads (${peakReads}) must stay <= maxConcurrentVerifications (2)`);
    assert.equal(coreA.getPendingVerificationCount(), 0);
    assert.equal(coreA._epochs.size, 0, 'all 500 device epochs (including capped ones) must be cleaned up');
    assert.equal(clockA.pendingCount, 0);
    assert.ok(elapsedGroupMs < 500, `500-device groupcast burst took ${elapsedGroupMs.toFixed(1)}ms (expected < 500ms)`);

    // Part B: 500-device uncovered unicast burst with mid-queue supersedes stays O(N) and fast.
    const clockB = new FakeClock();
    const sentUnicasts = [];
    let activeUnicasts = 0;
    let peakUnicasts = 0;

    const coreB = new StormShaperCore(
        {
            async sendGroupcast() {},
            async sendUnicast(deviceId) {
                activeUnicasts += 1;
                if (activeUnicasts > peakUnicasts) peakUnicasts = activeUnicasts;
                sentUnicasts.push(deviceId);
                await Promise.resolve();
                activeUnicasts -= 1;
            },
            async readState() {
                return 'OFF';
            },
        },
        {
            coalesceWindowMs: 50,
            maxConcurrentUnicasts: 2,
        },
        clockB,
    );

    const t1 = performance.now();
    for (const id of bulbs) {
        coreB.enqueue(id, 'OFF', []);
    }
    await clockB.advance(50);
    // Supersede 50 devices directly out of the populated 498-entry _unicastQueue (O(1) Map deletes).
    let supersededFromQueue = 0;
    for (let i = 9; i < N; i += 10) {
        if (coreB._unicastQueue.has(bulbs[i])) {
            supersededFromQueue += 1;
            coreB.supersede(bulbs[i]);
        }
    }
    assert.ok(supersededFromQueue >= 40, 'should supersede devices directly from populated _unicastQueue');

    let guard = 0;
    while ((coreB._unicastQueue.size > 0 || coreB._activeUnicasts > 0) && guard < 200) {
        await clockB.flushMicrotasks(20);
        guard += 1;
    }
    const elapsedUnicastMs = performance.now() - t1;

    assert.equal(sentUnicasts.length, N - supersededFromQueue, 'all non-superseded unicasts must be dispatched');
    assert.ok(peakUnicasts <= 2, `peak concurrent unicasts (${peakUnicasts}) must stay <= 2`);
    assert.equal(coreB._unicastQueue.size, 0);
    assert.equal(coreB._epochs.size, 0);
    assert.ok(elapsedUnicastMs < 500, `500-device unicast burst took ${elapsedUnicastMs.toFixed(1)}ms (expected < 500ms)`);
});
