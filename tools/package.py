from pathlib import Path
import hashlib
import json
import os
import re
import subprocess
import zipfile

root = Path(__file__).resolve().parents[1]
manifest = json.loads((root / 'plugin.json').read_text())
assert manifest['id'].split('.')[0] == manifest['publisher']
assert manifest['runtime']['resident'] is True
assert manifest['contributes']['providers'][0]['baseUrl'] == 'http://127.0.0.1:19861/v1'
refs = [manifest['runtime']['entry'], manifest['contributes']['configPage']]
refs += [x['inputSchema'] for x in manifest['contributes']['tools']]
refs += [x['page'] for x in manifest['contributes']['uiEntries'] if 'page' in x]
for ref in refs:
    assert (root / ref).is_file(), 'Missing manifest reference: ' + ref
for file in (root / 'dist').glob('*.js'):
    subprocess.run(['node', '--check', str(file)], check=True)
page = (root / manifest['contributes']['configPage']).read_text()
bridge = '<script src="/__aicode/aicode.js"></script>'
assert bridge in page, 'Missing AiCode host bridge script'
assert page.index(bridge) < page.index("'use strict';"), 'Host bridge must load before application script'
subprocess.run(['node', str(root / 'tools/page-bridge-test.cjs')], check=True)
for script in re.findall(r'<script(?:\s[^>]*)?>([\s\S]*?)</script>', page):
    subprocess.run(['node', '--check', '-'], input=script, text=True, check=True)
main = (root / manifest['runtime']['entry']).read_text()
for handler in re.findall(r"aicode\.invoke\(['\"]([^'\"]+)", page):
    assert ("'" + handler + "'") in main, 'Missing UI handler: ' + handler
files = {root / 'plugin.json', root / 'NOTICE'}
for ref in refs:
    files.add(root / ref)
for directory in ['dist', 'pages']:
    files.update(p for p in (root / directory).rglob('*') if p.is_file())
files = sorted(files)
assert len(files) <= 512
assert sum(p.stat().st_size for p in files) <= 32 * 1024 * 1024
original_keys = []
attachment = Path(os.environ.get('XINGCHI_ORIGINAL_ATTACHMENT', str(root.parent / '.aicode/attachments/relay-1.zip')))
if attachment.is_file():
    with zipfile.ZipFile(attachment) as archive:
        config = json.loads(archive.read('relay/config.json'))
        for value in [config.get('apiKey'), *config.get('extraHeaders', {}).values()]:
            if isinstance(value, str) and len(value) >= 12:
                original_keys.append(value.encode())
for file in files:
    assert file.stat().st_size <= 4 * 1024 * 1024
    assert not any(key in file.read_bytes() for key in original_keys), 'Source credential leaked into package'
output = root.parent / (manifest['id'] + '_' + manifest['version'] + '.zip')
with zipfile.ZipFile(output, 'w', zipfile.ZIP_DEFLATED) as archive:
    for file in files:
        name = file.relative_to(root).as_posix()
        assert not name.startswith('/') and '..' not in name.split('/') and '\\' not in name
        archive.write(file, name)
with zipfile.ZipFile(output) as archive:
    assert archive.testzip() is None
    assert 'plugin.json' in archive.namelist()
    assert len({n.lower() for n in archive.namelist()}) == len(archive.namelist())
assert output.stat().st_size <= 16 * 1024 * 1024
print(json.dumps({'path': str(output), 'files': len(files), 'bytes': output.stat().st_size, 'sha256': hashlib.sha256(output.read_bytes()).hexdigest(), 'credential_scan': 'PASS', 'manifest_references': 'PASS', 'syntax': 'PASS', 'zip_crc': 'PASS'}, ensure_ascii=False, indent=2))
