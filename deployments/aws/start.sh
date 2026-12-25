#!/usr/bin/env bash
# Run in the extracted Linux package, both on EC2 and in the CI smoke test.
set -euo pipefail
if [[ ! -f .env ]]; then
  (
    umask 077
    for name in API_KEY ADMIN_KEY DB_PASSWORD GRAFANA_PASSWORD; do
      value=$(openssl rand -hex 32)
      echo "$name=$value"
    done > .env.new
    mv .env.new .env
  )
fi

# A Windows tar archive can lose the executable bit.
chmod 755 image/eventflow
chmod -R a+rX monitoring
compose=(docker compose -p eventflow-aws -f compose.yaml -f deployments/aws/compose.yaml)
"${compose[@]}" config --quiet
docker build -t eventflow:aws image
"${compose[@]}" up -d --no-build --quiet-pull

for attempt in {1..60}; do
  if curl -fs --max-time 3 http://127.0.0.1:8080/readyz >/dev/null; then
    echo 'EventFlow gateway is ready'
    exit 0
  fi
  sleep 2
done
"${compose[@]}" ps -a
echo 'Gateway readiness timed out' >&2
exit 1
