#!/usr/bin/env bash
# Run as root on the dedicated Amazon Linux host, from a verified release.
set -euo pipefail
exec 9>/run/eventflow-deploy.lock
flock -n 9 || { echo "Another deployment is running" >&2; exit 1; }

if ! command -v docker >/dev/null; then
  dnf install -y docker openssl
  # Bound container output on the small demo disk.
  install -d /etc/docker
  echo '{"log-driver":"local","log-opts":{"max-size":"10m","max-file":"3"}}' >/etc/docker/daemon.json
fi
systemctl enable --now docker

plugin=/usr/local/lib/docker/cli-plugins/docker-compose
checksum=7af95166a730b87e172d4fc9aefea8725d3c6c7327d59149267b452114ddb7d4
if ! echo "$checksum  $plugin" | sha256sum --check --status 2>/dev/null; then
  curl -fsSL --retry 3 https://github.com/docker/compose/releases/download/v2.39.4/docker-compose-linux-x86_64 -o compose-plugin
  echo "$checksum  compose-plugin" | sha256sum --check
  install -D -m 755 compose-plugin "$plugin"
fi

install -d -m 700 /opt/eventflow
cp -R image compose.yaml deployments monitoring /opt/eventflow/
cd /opt/eventflow
bash deployments/aws/start.sh
