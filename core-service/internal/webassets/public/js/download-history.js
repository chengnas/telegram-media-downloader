import { api } from './api.js';
import { t, tf, onLanguageChange } from './i18n.js';

// A receipt is local bookkeeping, never proof that a NAS copy still exists.
export function createDownloadHistory({ document: doc = document, client = api, request = fetch,
    url = URL, later = setTimeout, reload = () => {}, changed = () => {} } = {}) {
    const el = (id) => doc.getElementById(id);
    let loaded = false;
    let busy = false;
    let sequence = 0;
    let status = null;
    let failure = null;
    function render() {
        const toggle = el('rememberHistoryToggle');
        if (!toggle) return;
        toggle.disabled = !loaded;
        toggle.setAttribute('aria-checked', String(toggle.classList.contains('active')));
        for (const id of ['download-history-refresh', 'download-history-backfill', 'download-history-export']) {
            if (el(id)) el(id).disabled = !loaded || busy;
        }
        const output = el('download-history-status');
        if (!output) return;
        if (failure) {
            output.textContent = tf('settings.history.failed', { msg: failure }, 'Download history failed: {msg}. Retry using Refresh or the failed action.');
        } else if (busy) {
            output.textContent = t('settings.history.loading', 'Loading download receipts…');
        } else if (status) {
            output.textContent = tf('settings.history.status', status,
                'Saved state: {enabled}. Receipts: {entries} · With hash: {withHash} · Without hash: {withoutHash}. Ledger: {path}');
        } else {
            output.textContent = t('settings.history.config_required', 'Settings have not loaded. Reload settings before changing or exporting receipts.');
        }
        if (el('download-history-reload')) el('download-history-reload').hidden = loaded;
    }
    async function refresh() {
        if (!loaded || busy) return;
        const current = ++sequence;
        busy = true;
        failure = null;
        render();
        try {
            const value = await client.get('/api/download-history');
            if (current !== sequence) return;
            status = { ...value, enabled: value.enabled ? t('settings.history.on', 'On') : t('settings.history.off', 'Off') };
            // Store raw state too so switching languages re-renders it.
            status.rawEnabled = value.enabled;
        } catch (e) {
            if (current === sequence) { status = null; failure = e?.message || String(e); }
        } finally {
            if (current === sequence) { busy = false; render(); }
        }
    }
    async function action(kind) {
        if (!loaded || busy) return;
        busy = true;
        failure = null;
        render();
        try {
            if (kind === 'backfill') {
                await client.post('/api/download-history/backfill', {});
            } else {
                // Fetch first: a failed HTTP response must not be downloaded as JSONL.
                const response = await request('/api/download-history/export', { credentials: 'same-origin' });
                if (!response.ok) {
                    let message = `HTTP ${response.status}`;
                    try { message = (await response.json()).error || message; } catch { /* non-JSON error */ }
                    throw new Error(message);
                }
                const objectURL = url.createObjectURL(await response.blob());
                const link = doc.createElement('a');
                link.href = objectURL;
                link.download = 'download-history.jsonl';
                doc.body.append(link);
                try { link.click(); } finally { link.remove(); later(() => url.revokeObjectURL(objectURL), 1000); }
            }
        } catch (e) {
            failure = e?.message || String(e);
        } finally {
            busy = false;
            render();
        }
        if (!failure && kind === 'backfill') await refresh();
    }
    const toggle = el('rememberHistoryToggle');
    if (toggle) toggle.onclick = () => {
        if (!loaded) return;
        toggle.classList.toggle('active');
        render();
        changed();
    };
    if (el('download-history-refresh')) el('download-history-refresh').onclick = refresh;
    if (el('download-history-backfill')) el('download-history-backfill').onclick = () => action('backfill');
    if (el('download-history-export')) el('download-history-export').onclick = () => action('export');
    if (el('download-history-reload')) el('download-history-reload').onclick = reload;
    onLanguageChange(() => {
        if (status) status.enabled = status.rawEnabled ? t('settings.history.on', 'On') : t('settings.history.off', 'Off');
        render();
    });
    render();
    return {
        refresh,
        setConfig(config) {
            ++sequence;
            busy = false;
            loaded = config !== null;
            status = null;
            failure = null;
            if (toggle && loaded) toggle.classList.toggle('active', config.rememberHistory === true);
            render();
        },
    };
}
