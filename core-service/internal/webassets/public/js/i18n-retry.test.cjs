const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');

function harness(fetch) {
    const values = new Map();
    const context = {
        fetch, URL,
        localStorage: { getItem: k => values.get(k), setItem: (k, v) => values.set(k, v) },
        navigator: { language: 'en' },
        document: { documentElement: {}, querySelectorAll: () => [] },
    };
    vm.createContext(context);
    const source = fs.readFileSync(require.resolve('./i18n.js'), 'utf8')
        .replaceAll('import.meta.url', JSON.stringify('https://example.test/js/i18n.js?v=test'))
        .replace(/^export /gm, '');
    vm.runInContext(source, context);
    return context;
}

test('failed English request is retried, then successful dictionary is cached', async () => {
    let calls = 0;
    const ctx = harness(async () => {
        if (++calls === 1) throw new Error('offline');
        return { ok: true, json: async () => ({ greeting: 'Hello' }) };
    });
    await ctx.setLang('en');
    assert.equal(ctx.t('greeting', 'fallback'), 'fallback');
    await ctx.setLang('en');
    assert.equal(ctx.t('greeting'), 'Hello');
    await ctx.setLang('en');
    assert.equal(calls, 2);
});

test('failed target language is not permanently replaced by fallback', async () => {
    let targetCalls = 0;
    const ctx = harness(async url => {
        if (url.includes('/en.json')) return { ok: true, json: async () => ({ greeting: 'Hello' }) };
        if (++targetCalls === 1) return { ok: false };
        return { ok: true, json: async () => ({ greeting: '你好' }) };
    });
    await ctx.setLang('zh-CN');
    assert.equal(ctx.t('greeting'), 'Hello');
    await ctx.setLang('zh-CN');
    assert.equal(ctx.t('greeting'), '你好');
    assert.equal(targetCalls, 2);
});

test('failed English fallback is retried even when the target pack loaded', async () => {
    let englishCalls = 0;
    const ctx = harness(async url => {
        if (url.includes('/en.json')) {
            if (++englishCalls === 1) throw new Error('offline');
            return { ok: true, json: async () => ({ fallbackOnly: 'Recovered' }) };
        }
        return { ok: true, json: async () => ({ greeting: '你好' }) };
    });
    await ctx.setLang('zh-CN');
    assert.equal(ctx.t('fallbackOnly', 'missing'), 'missing');
    await ctx.setLang('zh-CN');
    assert.equal(ctx.t('fallbackOnly'), 'Recovered');
    assert.equal(englishCalls, 2);
});
