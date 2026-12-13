#!/usr/bin/env bash
set -Eeuo pipefail
umask 077
B=$(cd "$(dirname "$0")" && pwd)
[[ $# == 2 ]] || { echo 'Usage: bash install.sh /path/CDR_DEV.zip /path/plugin.zip'; exit 2; }
DATA=$(realpath "$1"); PLUGIN=$(realpath "$2")
[[ -f $DATA && -f $PLUGIN ]]
bash "$B/preflight.sh"
printf '%s  %s\n' 59864421f486e0a51e0e8831128a60da3b83e94e88ee23b2967fab5198cbc747 "$PLUGIN" | sha256sum -c -
W=$(mktemp -d "$HOME/cdr-deploy-XXXXXX")
echo "Workspace: $W"
git clone https://github.com/ishirvani/cdr-streaming-platform.git "$W/repo"
git -C "$W/repo" checkout --detach a4c660b701515ede7af6d3be0c167f2ce1aa44b5
unzip -q "$DATA" -d "$W/data"
mkdir -p "$W/grafana/plugins" "$W/grafana/datasources" "$W/grafana/providers" "$W/grafana/dashboards"
unzip -q "$PLUGIN" -d "$W/grafana/plugins"
sudo docker pull grafana/grafana:11.6.0
(cd "$W/repo" && bash scripts/evaluator_dev.sh --fresh-vm "$W/data/dev") | tee "$W/evaluator.log"
grep -q 'EVALUATOR_DEV_API: PASS' "$W/evaluator.log"
E=$(sed -n 's/^Evidence: \([^ ]*\).*$/\1/p' "$W/evaluator.log" | head -1)
[[ -f "$E/reader.secret" && -x "$E/api-venv/bin/python" ]]
printf '%s\n' "$E" > "$W/evidence-path"
python3 - "$W" "$E" <<'PY'
import json,secrets,sys
from pathlib import Path
w,e=map(Path,sys.argv[1:]); g=w/'grafana'
(g/'datasources/cdr.yaml').write_text(json.dumps({'apiVersion':1,'datasources':[{'name':'CDR DEV','uid':'fg6ybtm7j9b7kb','type':'grafana-clickhouse-datasource','access':'proxy','jsonData':{'host':'127.0.0.1','port':8123,'protocol':'http','username':'cdr_api_reader','defaultDatabase':'cdr_dev'},'secureJsonData':{'password':(e/'reader.secret').read_text().strip()}}]}))
(g/'providers/cdr.yaml').write_text(json.dumps({'apiVersion':1,'providers':[{'name':'CDR','folder':'CDR Project','type':'file','disableDeletion':True,'options':{'path':'/var/lib/grafana/dashboards'}}]}))
(w/'grafana.env').write_text('GF_SECURITY_ADMIN_PASSWORD='+secrets.token_hex(24)+'\nGF_SERVER_HTTP_ADDR=127.0.0.1\n')
PY
cp "$W/repo/dashboard/member04/dashboard.json" "$W/grafana/dashboards/"
sudo chown -R 472:472 "$W/grafana"
sudo docker run -d --name cdr-grafana --network host --restart unless-stopped --env-file "$W/grafana.env" -v cdr-grafana-data:/var/lib/grafana -v "$W/grafana/plugins:/var/lib/grafana/plugins:ro" -v "$W/grafana/datasources:/etc/grafana/provisioning/datasources:ro" -v "$W/grafana/providers:/etc/grafana/provisioning/dashboards:ro" -v "$W/grafana/dashboards:/var/lib/grafana/dashboards:ro" grafana/grafana:11.6.0
bash "$B/verify.sh" "$W"
echo "Workspace: $W; Grafana credentials: $W/grafana.env (private)"
