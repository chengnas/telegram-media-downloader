const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');

function harness() {
    const source = fs.readFileSync(require.resolve('./statusbar.js'), 'utf8');
    const stats = source.slice(source.indexOf('function _applyStatsToBar'), source.indexOf('async function paintVersion'));
    const space = source.slice(source.indexOf('let spaceSequence = 0;'), source.indexOf('export function initStatusBar'));
    const el = { textContent: '', title: '' };
    const context = { document: { getElementById: id => id === 'engine-space' ? el : null },
        i18nT: (_, fallback) => fallback, formatBytes: String, AbortSignal, api: {}, fetch: null };
    vm.createContext(context);
    vm.runInContext(`const $ = id => document.getElementById(id); ${space}\n${stats}`, context);
    return { context, el };
}
function deferred() {
    let resolve;
    const promise = new Promise(r => { resolve = r; });
    return { promise, resolve };
}

test('older stats response cannot replace a newer space response', async () => {
    const { context, el } = harness();
    const stats = deferred(), space = deferred();
    context.api.get = () => stats.promise;
    context.fetch = () => space.promise;
    const a = context.refreshStats();
    const b = context.refreshSpace();
    space.resolve({ ok: true, json: async () => ({ remaining: 200, source: 'limit' }) });
    await b;
    stats.resolve({ remaining: 100, remainingSource: 'limit' });
    await a;
    assert.equal(el.textContent, 'Remaining 200');
    assert.match(el.title, /cached scans/);
});

test('push and failed space read invalidate older HTTP responses', async () => {
    const { context, el } = harness();
    const stats = deferred();
    context.api.get = () => stats.promise;
    const a = context.refreshStats();
    context._applyStatsToBar({ remainingUnavailable: true });
    stats.resolve({ remaining: 100, remainingSource: 'limit' });
    await a;
    assert.equal(el.textContent, 'Remaining --');
});
