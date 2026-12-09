#!/usr/bin/env bash
#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
#
# The schema compatibility contract, checked end to end: this release migrates an empty
# PostgreSQL database and seeds rows only it writes (an S3 storage, a product and a
# staging task on it); the previous release's server then lists, reads, updates and
# transfers against them without a 5xx it cannot explain or a crash; and this release
# reads back what the previous one wrote.
#
# Usage: AIRAVATA_DB_DSN=postgres://… PREV_REF=origin/master dev-tools/ci/previous-release.sh
set -euo pipefail

: "${AIRAVATA_DB_DSN:?set AIRAVATA_DB_DSN to an empty PostgreSQL database}"
PREV_REF=${PREV_REF:-origin/master}
WORK=$(mktemp -d)
NEW_PORT=19095
PREV_PORT=19096
export AIRAVATA_ROOT_ACCOUNT_TOKEN=ci-previous-release AIRAVATA_DB_AUTO_MIGRATE=false AIRAVATA_DASHBOARD_ENABLED=false

cleanup() {
  for pid in "$WORK"/*.pid; do [ -e "$pid" ] && kill "$(cat "$pid")" 2>/dev/null || true; done
  git worktree remove --force "$WORK/prev-src" 2>/dev/null || true
}
trap cleanup EXIT

echo "== building this release and $PREV_REF"
go build -o "$WORK/new" ./cmd/airavata-server
git worktree add --detach "$WORK/prev-src" "$PREV_REF" >/dev/null
(cd "$WORK/prev-src" && go build -o "$WORK/prev" ./cmd/airavata-server)
"$WORK/new" migrate up

start() { # binary port
  SERVER_PORT=$2 AIRAVATA_PUBLIC_URL="http://localhost:$2" AIRAVATA_WORKFLOW_BACKEND_SQLITE_PATH="$WORK/workflows-$2.sqlite" \
    "$1" >"$WORK/server-$2.log" 2>&1 &
  echo $! >"$WORK/$2.pid"
  for _ in $(seq 1 60); do
    curl -sf "localhost:$2/health" >/dev/null && return 0
    sleep 1
  done
  cat "$WORK/server-$2.log"
  return 1
}
stop() {
  kill "$(cat "$WORK/$1.pid")" 2>/dev/null || true
  wait "$(cat "$WORK/$1.pid")" 2>/dev/null || true
  rm -f "$WORK/$1.pid"
}

# call PORT METHOD PATH [BODY]: prints the body to $WORK/out and the status to stdout.
call() {
  local args=(-s -o "$WORK/out" -w '%{http_code}' -X "$2" -H "Authorization: Bearer $AIRAVATA_ROOT_ACCOUNT_TOKEN")
  if [ $# -ge 4 ]; then args+=(-H 'Content-Type: application/json' -d "$4"); fi
  curl "${args[@]}" "localhost:$1$3"
}
# want PORT METHOD PATH BODY CODES...: fails unless the status is one of CODES.
want() {
  local port=$1 method=$2 path=$3 body=$4 code
  shift 4
  code=$(call "$port" "$method" "$path" "$body")
  for ok in "$@"; do [ "$code" = "$ok" ] && return 0; done
  echo "FAIL $method $path on :$port answered $code, want one of $*: $(cat "$WORK/out")"
  return 1
}
field() { python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))[sys.argv[2]])' "$WORK/out" "$1"; }

echo "== seeding rows only this release writes"
start "$WORK/new" $NEW_PORT
want $NEW_PORT POST /api/v1/ssh-credentials '{"sshCredentialName":"ci","publicKey":"ssh-ed25519 AAAA","privateKey":"PRIVATE"}' 201
KEY=$(field sshCredentialId)
want $NEW_PORT POST /api/v1/scp-data-storages "{\"dataName\":\"scp\",\"hostName\":\"scp.invalid\",\"loginUser\":\"ci\",\"sshCredentialId\":\"$KEY\"}" 201
SCP=$(field dataId)
want $NEW_PORT POST /api/v1/credentials '{"credentialName":"s3","kind":"AWS_ACCESS_KEY","secret":{"accessKeyId":"AKIA","secretAccessKey":"secret"}}' 201
CRED=$(field credentialId)
want $NEW_PORT POST /api/v1/data-storages "{\"dataName\":\"s3\",\"kind\":\"S3\",\"credentialId\":\"$CRED\",\"config\":{\"bucket\":\"ci\",\"endpoint\":\"http://s3.invalid:7070\",\"forcePathStyle\":true}}" 201
S3=$(field dataId)
want $NEW_PORT POST /api/v1/data-products "{\"dataName\":\"on-s3\",\"isFile\":true,\"path\":\"runs/x.csv\",\"dataStorageId\":\"$S3\"}" 201
S3_PRODUCT=$(field dataId)
want $NEW_PORT POST /api/v1/data-products "{\"dataName\":\"on-scp\",\"isFile\":true,\"path\":\"/data/x.csv\",\"dataStorageId\":\"$SCP\"}" 201
SCP_PRODUCT=$(field dataId)
want $NEW_PORT POST /api/v1/slurm-clusters '{"clusterName":"ci","headnodeHost":"cluster.invalid","headnodePort":22}' 201
CLUSTER=$(field slurmClusterId)
want $NEW_PORT POST /api/v1/slurm-cluster-configs "{\"name\":\"ci\",\"slurmClusterId\":\"$CLUSTER\",\"loginUser\":\"ci\",\"workRoot\":\"/scratch/ci\",\"sshCredentialId\":\"$KEY\"}" 201
CONFIG=$(field slurmClusterConfigId)
want $NEW_PORT POST /api/v1/application-templates '{"templateName":"ci","inputs":[],"outputs":[]}' 201
TEMPLATE=$(field templateId)
want $NEW_PORT POST /api/v1/slurm-deployments "{\"templateId\":\"$TEMPLATE\",\"slurmRunSection\":\"run\",\"slurmClusterId\":\"$CLUSTER\",\"defaultBatchJobConfig\":{\"wallTimeMinutes\":5,\"allocation\":\"A\"}}" 201
DEPLOYMENT=$(field deploymentId)
want $NEW_PORT POST /api/v1/processes "{\"processType\":\"BATCH_JOB\",\"batchProcess\":{\"deploymentId\":\"$DEPLOYMENT\",\"slurmClusterConfigId\":\"$CONFIG\",\"batchJobConfig\":{\"wallTimeMinutes\":5,\"allocation\":\"A\"},\"inputMappings\":[],\"outputMappings\":[]}}" 201
PROCESS=$(field processId)
want $NEW_PORT POST "/api/v1/processes/$PROCESS/data-staging-tasks" "{\"sourceDataStorageType\":\"HPC\",\"sourceDataStorageId\":\"$CONFIG\",\"sourcePath\":\"/scratch/ci/out.csv\",\"destinationDataStorageType\":\"S3\",\"destinationDataStorageId\":\"$S3\",\"destinationPath\":\"runs/out.csv\"}" 201
stop $NEW_PORT

echo "== the previous release ($PREV_REF) on the migrated database"
start "$WORK/prev" $PREV_PORT
want $PREV_PORT GET /api/v1/scp-data-storages '' 200
want $PREV_PORT GET "/api/v1/scp-data-storages/$S3" '' 200
want $PREV_PORT GET "/api/v1/scp-data-storages/$SCP" '' 200
want $PREV_PORT PUT "/api/v1/scp-data-storages/$SCP" "{\"dataName\":\"scp-renamed\",\"hostName\":\"scp.invalid\",\"loginUser\":\"ci\",\"sshCredentialId\":\"$KEY\"}" 200
want $PREV_PORT GET "/api/v1/data-products/$S3_PRODUCT" '' 200
want $PREV_PORT GET "/api/v1/data-products/$SCP_PRODUCT" '' 200
want $PREV_PORT GET "/api/v1/processes/$PROCESS/data-staging-tasks" '' 200
# The S3 storage reads as an SCP host that never resolves: a transfer fails, the server survives.
call $PREV_PORT GET "/api/v1/data-products/$S3_PRODUCT/content" >/dev/null || true
want $PREV_PORT GET /health '' 200
want $PREV_PORT POST /api/v1/scp-data-storages "{\"dataName\":\"from-prev\",\"hostName\":\"prev.invalid\",\"loginUser\":\"ci\",\"sshCredentialId\":\"$KEY\"}" 201
FROM_PREV=$(field dataId)
want $PREV_PORT DELETE "/api/v1/data-products/$SCP_PRODUCT" '' 204
if grep -q 'panic' "$WORK/server-$PREV_PORT.log"; then
  echo "FAIL the previous release panicked:"; cat "$WORK/server-$PREV_PORT.log"; exit 1
fi
stop $PREV_PORT

echo "== this release reads what the previous one wrote"
start "$WORK/new" $NEW_PORT
want $NEW_PORT GET "/api/v1/data-storages/$FROM_PREV" '' 200
python3 -c 'import json,sys; c=json.load(open(sys.argv[1]))["config"]; sys.exit(0 if c.get("host")=="prev.invalid" else 1)' "$WORK/out" ||
  { echo "FAIL a storage the previous release wrote has no config: $(cat "$WORK/out")"; exit 1; }
want $NEW_PORT GET "/api/v1/data-storages/$S3" '' 200
stop $NEW_PORT
echo "previous-release compatibility: ok"
