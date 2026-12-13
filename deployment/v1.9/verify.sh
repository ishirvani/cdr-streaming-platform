#!/usr/bin/env bash
set -euo pipefail
W=$(realpath "${1:?workspace required}")
grep -q 'EVALUATOR_DEV_API: PASS' "$W/evaluator.log"
curl -fsS http://127.0.0.1:8123/ping
for i in $(seq 1 60); do if curl -fsS http://127.0.0.1:3000/api/health >/dev/null 2>&1; then break; fi; sleep 2; done
python3 - "$W" <<'PY'
import sys,json,urllib.request,base64
from pathlib import Path
w=Path(sys.argv[1]); pw=dict(x.split('=',1) for x in (w/'grafana.env').read_text().splitlines())['GF_SECURITY_ADMIN_PASSWORD']
def get(path):
 r=urllib.request.Request('http://127.0.0.1:3000/api/'+path,headers={'Authorization':'Basic '+base64.b64encode(('admin:'+pw).encode()).decode()})
 with urllib.request.urlopen(r,timeout=30) as f:return json.load(f)
assert get('health')['database']=='ok'
h=get('datasources/uid/fg6ybtm7j9b7kb/health'); assert h.get('status')=='OK',h
assert len(get('dashboards/uid/cdr-m04-dev-network-26')['dashboard']['panels'])==15
print('Grafana datasource and dashboard provisioning PASS')
PY
