"""Actual browser/API/receipt-file integration against an isolated native server."""
from pathlib import Path
import hashlib
import json
import os
import re
import socket
import sqlite3
import subprocess
import tempfile
import time
from playwright.sync_api import sync_playwright, expect

room = Path(__file__).resolve().parents[2]
scratch = room / 'tmp/e2e'
scratch.mkdir(parents=True, exist_ok=True)
binary = Path(os.environ.get('TGDL_E2E_BINARY', str(room / 'core-service/tgdl-server'))).resolve()
with tempfile.TemporaryDirectory(prefix='receipt-browser-', dir=scratch) as temporary:
    root = Path(temporary)
    data = root / 'data'
    data.mkdir()
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        port = sock.getsockname()[1]
    base = f'http://127.0.0.1:{port}'
    with (root / 'server.log').open('w') as log:
        process = subprocess.Popen([str(binary)], env=dict(os.environ, TGDL_DATA_DIR=str(data),
            TGDL_BIND_HOST='127.0.0.1', PORT=str(port), TGDL_SECURE_COOKIES='0'), stdout=log, stderr=log)
        try:
            with sync_playwright() as pw:
                browser = pw.chromium.launch(headless=True, **({'executable_path': os.environ['TGDL_CHROMIUM']} if os.environ.get('TGDL_CHROMIUM') else {}))
                context = browser.new_context(viewport={'width': 390, 'height': 900}, accept_downloads=True)
                context.route('**/*', lambda route: route.continue_() if route.request.url.startswith(base + '/') else route.abort())
                page = context.new_page()
                errors = []
                page.on('pageerror', lambda error: errors.append(str(error)))
                for _ in range(100):
                    try:
                        if context.request.get(base + '/health').ok:
                            break
                    except Exception:
                        pass
                    time.sleep(.1)
                else:
                    raise AssertionError('native server readiness timeout')
                assert context.request.post(base + '/api/auth/setup', data={'password': 'receipt-browser-only-password'}).ok
                # Real SQLite catalog fixture: bytes have already been moved off
                # the downloader, but their recorded completion hash remains.
                digest = hashlib.sha256(b'hello').hexdigest()
                conn = sqlite3.connect(data / 'db.sqlite')
                conn.execute("INSERT INTO downloads(group_id,message_id,file_name,file_path,file_type,file_size,status,file_hash,telegram_media_kind,telegram_media_id,telegram_media_size) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                             ('42', 7, 'a.bin', 'group/a.bin', 'document', 5, 'completed', digest, 'document', '123', 5))
                conn.commit()
                before = conn.execute('SELECT count(*) FROM tgdl_work').fetchone()[0]
                conn.close()
                page.goto(base + '/#/settings/downloads', wait_until='domcontentloaded')
                toggle = page.locator('#rememberHistoryToggle')
                expect(toggle).to_be_visible()
                expect(toggle).to_be_enabled()
                expect(toggle).not_to_have_class(re.compile(r'\bactive\b'))
                toggle.click()
                def wait_saved(expected):
                    for _ in range(120):
                        if context.request.get(base + '/api/config').json()['download'].get('rememberHistory') is expected:
                            return
                        page.wait_for_timeout(100)
                    raise AssertionError('toggle did not persist expected state ' + str(expected))
                wait_saved(True)
                assert (data / 'download-history.jsonl').exists()
                rows = [json.loads(line) for line in (data / 'download-history.jsonl').read_text().splitlines()]
                assert len(rows) == 1 and rows[0]['sha256'] == digest and rows[0]['mediaId'] == '123', rows
                assert not (data / 'downloads/group/a.bin').exists()
                page.locator('#download-history-refresh').click()
                expect(page.locator('#download-history-status')).to_contain_text('1')
                with page.expect_download() as download_event:
                    page.locator('#download-history-export').click()
                exported = root / 'exported.jsonl'
                download_event.value.save_as(exported)
                assert [json.loads(line) for line in exported.read_text().splitlines()] == rows
                page.locator('#download-history-backfill').click()
                expect(page.locator('#download-history-backfill')).to_be_enabled()
                assert len((data / 'download-history.jsonl').read_text().splitlines()) == 1
                page.reload(wait_until='domcontentloaded')
                expect(toggle).to_have_class(re.compile(r'\bactive\b'))
                expect(toggle).to_be_enabled()
                toggle.click()
                wait_saved(False)
                assert (data / 'download-history.jsonl').read_text().splitlines()
                for width in [390, 1280]:
                    page.set_viewport_size({'width': width, 'height': 900})
                    assert not page.evaluate('document.documentElement.scrollWidth > innerWidth'), width
                # Demonstrate independent verification on the storage host using
                # the exported receipt, not a false 'remote verified' UI label.
                nas = root / 'nas'
                (nas / 'group').mkdir(parents=True)
                (nas / 'group/a.bin').write_bytes(b'hello')
                verify = subprocess.run(['python3', str(room / 'tools/verify_download_history.py'), str(exported), str(nas)], capture_output=True, text=True)
                assert verify.returncode == 0, verify.stderr + verify.stdout
                assert json.loads(verify.stdout)['counts'] == {'verified': 1}
                conn = sqlite3.connect(data / 'db.sqlite')
                assert conn.execute('SELECT count(*) FROM tgdl_work').fetchone()[0] == before
                conn.close()
                assert not errors, errors
                print('PASS actual mobile/desktop settings: enable -> missing-file catalog backfill -> durable JSONL -> Blob export -> idempotent backfill -> reload -> disable preserves ledger; no downloads enqueued; offline content verification passed')
                browser.close()
        finally:
            process.terminate()
            try:
                process.wait(timeout=20)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
