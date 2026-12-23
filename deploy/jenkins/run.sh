#!/usr/bin/env bash
# Starts Jenkins in Docker, runs the pipeline in this repository on it, and exits with its result.
set -euo pipefail
cd "$(dirname "$0")"
docker build -q -t weighbridge-jenkins .
docker rm -f jenkins >/dev/null 2>&1 || true
# The pipeline checks out the committed state of the repository, as it would from a Git server.
rm -rf /tmp/jenkins-repo && git clone -q --bare ../.. /tmp/jenkins-repo
git -C /tmp/jenkins-repo update-ref refs/heads/main "$(git -C ../.. rev-parse HEAD)"
chmod -R a+rX /tmp/jenkins-repo
docker run -d --name jenkins -p 8081:8080 -v /tmp/jenkins-repo:/repo:ro weighbridge-jenkins >/dev/null
docker exec -u root jenkins git config --system --add safe.directory '*'

job=http://localhost:8081/job/weighbridge
for _ in $(seq 90); do curl -fs "$job/api/json" >/dev/null && break; sleep 2; done
crumb=$(curl -fs -c /tmp/cookies "http://localhost:8081/crumbIssuer/api/json" | python3 -c 'import json, sys; print(json.load(sys.stdin)["crumb"])')
curl -fs -b /tmp/cookies -H "Jenkins-Crumb: $crumb" -X POST "$job/build" >/dev/null

result=null
for _ in $(seq 240); do
  result=$(curl -fs "$job/lastBuild/api/json" | python3 -c 'import json, sys; print(json.load(sys.stdin)["result"])' || echo None)
  [ "$result" != None ] && [ "$result" != null ] && break
  sleep 5
done
curl -fs "$job/lastBuild/consoleText" | tail -n 60
echo "Jenkins result: $result"
[ "$result" = SUCCESS ]
