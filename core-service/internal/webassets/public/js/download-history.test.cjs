const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');

const read = file => fs.readFileSync(require.resolve(file), 'utf8');
const plain = file => read(file).replace(/^import .*;\n/gm, '').replace(/^export /gm, '');
function element(id) {
    const classes = new Set();
    return { id, disabled: false, value: '', dataset: {}, attributes: {}, textContent: '',
        classList: {
            contains: name => classes.has(name),
            add: name => classes.add(name), remove: name => classes.delete(name),
            toggle(name, force) {
                const next = force === undefined ? !classes.has(name) : force;
                if (next) classes.add(name); else classes.delete(name);
                return next;
            },
        },
        setAttribute(k, v) { this.attributes[k] = v; },
        addEventListener() {}, querySelector: () => null,
    };
}
function harness() {
    const ids = ['rememberHistoryToggle', 'download-history-refresh', 'download-history-backfill',
        'download-history-export', 'download-history-reload', 'download-history-status', 'setting-skip-duplicates'];
    const elements = Object.fromEntries(ids.map(id => [id, element(id)]));
    const calls = [], downloads = [], timers = [], languageListeners = [];
    const doc = { getElementById: id => elements[id] || null,
        body: { dataset: { page: 'settings', role: 'admin' }, append: link => downloads.push(link), addEventListener() {} },
        createElement: () => ({ click() { this.clicked = true; }, remove() { this.removed = true; } }),
        addEventListener() {}, querySelectorAll: () => [],
    };
    let next = { enabled: true, entries: 9, withHash: 4, withoutHash: 5, path: '/data/history.jsonl' };
    let failGet = false, failPost = false;
    const api = {
        async get(path) { calls.push(['GET', path]); if (failGet) throw new Error('offline'); return next; },
        async post(path, body) { calls.push(['POST', path, body]); if (failPost) throw new Error('denied'); },
    };
    const context = {
        document: doc, api, console: { error() {}, warn() {} }, URL, fetch: async () => {},
        t: (key, fallback) => fallback,
        tf: (key, values, fallback) => fallback.replace(/\{(\w+)\}/g, (_, key) => values[key]),
        onLanguageChange: fn => languageListeners.push(fn),
        setTimeout: fn => { timers.push(fn); return timers.length; }, clearTimeout() {},
        queueMicrotask: fn => fn(), ws: { on() {} }, showToast() {},
    };
    context.i18nT = context.t; context.i18nTf = context.tf;
    vm.createContext(context);
    vm.runInContext(plain('./download-history.js'), context);
    return { context, elements, doc, api, calls, downloads, timers,
        failGet: value => { failGet = value; }, failPost: value => { failPost = value; },
        next: value => { next = value; },
        create(options = {}) { return context.createDownloadHistory({ document: doc, client: api, ...options }); },
        settings() {
            vm.runInContext(plain('./settings.js'), context);
            // Irrelevant advanced controls have their own tests. Keep the actual
            // payload builders, save/load entry points and autosave code here.
            vm.runInContext('gatherAdvanced = () => ({}); _notifyAutoSave = () => {};', context);
        },
        run(source) { return vm.runInContext(source, context); },
    };
}

test('switch is locked before config loads; defaults false and remains independent of skipDuplicates', () => {
    const h = harness(); let changed = 0;
    const panel = h.create({ changed: () => changed++ });
    const toggle = h.elements.rememberHistoryToggle;
    assert.equal(toggle.disabled, true);
    toggle.onclick(); assert.equal(changed, 0);
    panel.setConfig({});
    assert.equal(toggle.classList.contains('active'), false);
    toggle.onclick();
    assert.equal(toggle.attributes['aria-checked'], 'true');
    assert.equal(changed, 1);
    assert.equal(h.elements['setting-skip-duplicates'].classList.contains('active'), false);
    panel.setConfig({ rememberHistory: true });
    assert.equal(toggle.classList.contains('active'), true);
    panel.setConfig({ rememberHistory: 'true' });
    assert.equal(toggle.classList.contains('active'), false);
});

test('status renders real counters and path as text; load failure has working retry', async () => {
    const h = harness(); const panel = h.create();
    panel.setConfig({ rememberHistory: true });
    await panel.refresh();
    // Reading server status must never overwrite an unsaved local switch.
    assert.equal(h.elements.rememberHistoryToggle.classList.contains('active'), true);
    assert.match(h.elements['download-history-status'].textContent, /Receipts: 9 · With hash: 4 · Without hash: 5/);
    h.failGet(true); await panel.refresh();
    assert.match(h.elements['download-history-status'].textContent, /offline.*Retry/);
    h.failGet(false);
    h.next({ enabled: false, entries: 0, withHash: 0, withoutHash: 0, path: '<img onerror=alert(1)>' });
    await h.elements['download-history-refresh'].onclick();
    assert.match(h.elements['download-history-status'].textContent, /Receipts: 0/);
    assert.match(h.elements['download-history-status'].textContent, /<img onerror/);
    assert.equal(h.elements['download-history-refresh'].disabled, false);
});

test('completed history backfill uses only its POST and refresh, retries after errors', async () => {
    const h = harness(); h.create().setConfig({});
    h.failPost(true); await h.elements['download-history-backfill'].onclick();
    assert.match(h.elements['download-history-status'].textContent, /denied/);
    h.failPost(false); await h.elements['download-history-backfill'].onclick();
    assert.deepEqual(h.calls.map(row => row.slice(0, 2)), [
        ['POST', '/api/download-history/backfill'], ['POST', '/api/download-history/backfill'], ['GET', '/api/download-history'],
    ]);
});

test('export downloads server blob, revokes URL; HTTP failure is not saved and can retry', async () => {
    const h = harness(); let ok = false; const revoked = [];
    const blob = { uploaded: false, content: '{"mediaId":"123"}\n' };
    h.create({ request: async path => {
        assert.equal(path, '/api/download-history/export');
        return { ok, status: 403, json: async () => ({ error: 'admin required' }), blob: async () => blob };
    }, url: { createObjectURL(value) { assert.equal(value, blob); return 'blob:receipt'; }, revokeObjectURL: value => revoked.push(value) },
    later: fn => fn() }).setConfig({});
    await h.elements['download-history-export'].onclick();
    assert.equal(h.downloads.length, 0);
    assert.match(h.elements['download-history-status'].textContent, /admin required/);
    ok = true; await h.elements['download-history-export'].onclick();
    assert.equal(h.downloads[0].download, 'download-history.jsonl');
    assert.equal(h.downloads[0].clicked, true);
    assert.equal(h.downloads[0].removed, true);
    assert.deepEqual(revoked, ['blob:receipt']);
});

test('stale status response cannot unlock or populate a failed config load', async () => {
    const h = harness(); let resolve;
    const panel = h.create({ client: { get: () => new Promise(done => { resolve = done; }) } });
    panel.setConfig({}); const loading = panel.refresh();
    panel.setConfig(null);
    resolve({ enabled: true, entries: 99 }); await loading;
    assert.equal(h.elements.rememberHistoryToggle.disabled, true);
    assert.doesNotMatch(h.elements['download-history-status'].textContent, /99/);
});

test('both actual payload builders persist true and false; actual autosave posts bool', async () => {
    const h = harness(); h.settings(); h.run('_settingsReady = true;');
    for (const active of [true, false]) {
        h.elements.rememberHistoryToggle.classList.toggle('active', active);
        assert.equal(h.run('_gatherSettingsPayload().download.rememberHistory'), active);
        await h.context.saveSettings();
        let posts = h.calls.filter(row => row[0] === 'POST');
        assert.equal(posts.at(-1)[2].download.rememberHistory, active);
        await h.context._autoSaveFlush();
        posts = h.calls.filter(row => row[0] === 'POST');
        assert.equal(posts.at(-1)[2].download.rememberHistory, active);
        assert.equal(posts.at(-1)[2].download.skipDuplicates, false);
    }
});

test('before load and after real config-load failure, autosave/manual save cannot overwrite config', async () => {
    const h = harness(); h.settings();
    await h.context._autoSaveFlush(); await h.context.saveSettings(); h.context._scheduleAutoSave();
    assert.equal(h.calls.length, 0);
    h.failGet(true); await h.context.loadSettings();
    await h.context._autoSaveFlush(); await h.context.saveSettings(); h.context._scheduleAutoSave();
    assert.equal(h.calls.filter(row => row[0] === 'POST').length, 0);
    assert.equal(h.elements.rememberHistoryToggle.disabled, true);
    assert.equal(h.elements['download-history-reload'].hidden, false);
});

test('English and Chinese keys/placeholders match; missing locales use existing English fallback', () => {
    const en = JSON.parse(read('../locales/en.json')), zh = JSON.parse(read('../locales/zh-CN.json'));
    const keys = Object.keys(en).filter(key => key.startsWith('settings.history.'));
    for (const key of keys) {
        assert.ok(zh[key], key);
        assert.deepEqual(zh[key].match(/\{\w+\}/g)?.sort(), en[key].match(/\{\w+\}/g)?.sort());
    }
    assert.match(zh['settings.history.help'], /飞牛.*不代表|不代表飞牛/);
    assert.match(zh['settings.history.migration'], /强制重新下载.*关闭开关不会删除账本/);
    const html = read('../index.html');
    for (const key of [...html.matchAll(/data-i18n="(settings\.history\.[^"]+)"/g)].map(match => match[1])) assert.ok(en[key] && zh[key]);
});
