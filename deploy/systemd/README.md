# Schedar `systemd` Units

Hardened `systemd` service definitions for running Schedar on Linux servers:

- [`schedar-standalone.service`](./schedar-standalone.service) — single-node SQLite mode
- [`schedar-server.service`](./schedar-server.service) — control plane (PostgreSQL HA)
- [`schedar-worker.service`](./schedar-worker.service) — remote worker agent

## Installation

```bash
# 1. Create dedicated system user and directories
sudo useradd --system --home-dir /var/lib/schedar --create-home --shell /usr/sbin/nologin schedar
sudo install -d -o root -g schedar -m 0750 /etc/schedar

# 2. Install release binaries
sudo install -m 0755 schedar schedarctl /usr/local/bin/

# 3. Copy and configure environment file(s)
sudo install -o root -g schedar -m 0640 deploy/systemd/schedar-server.env.example /etc/schedar/schedar-server.env
sudo install -o root -g schedar -m 0640 deploy/systemd/schedar-worker.env.example /etc/schedar/schedar-worker.env

# 4. Run database migrations before starting control plane
sudo -u schedar env $(grep -v '^#' /etc/schedar/schedar-server.env | xargs) \
  /usr/local/bin/schedar migrate

# 5. Install and enable unit(s)
sudo install -m 0644 deploy/systemd/schedar-server.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now schedar-server.service
```

Check status and logs:

```bash
systemctl status schedar-server.service
journalctl -u schedar-server.service -f
```
