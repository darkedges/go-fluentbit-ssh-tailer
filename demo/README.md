# Demo

This demo shows the FluentBit SSH Tailer plugin with per-file routing, collecting logs from a remote SSH server.

## Quick Start with Docker Compose

### Prerequisites

1. Generate SSH key pair:

```console
ssh-keygen -f id_ed25519 -N ""
```

1. Build the FluentBit image:

```console
# From the project root
docker build -t fluentbit-ssh-tailer:latest .
```

### Run the Demo

Start all services:

```console
docker-compose up
```

This will start:

- **SSH Server**: OpenSSH server on port 2222
- **Log Generator**: Writes logs to `app.log` (every 10s) and `error.log` (every 5s)
- **FluentBit**: Tails the remote logs and routes them to separate files

### View Outputs

The logs will be written to the `output/` directory:

```console
# View app logs
tail -f output/app.log

# View error logs
tail -f output/error.log

# View all logs (catch-all)
tail -f output/all.log
```

### Configuration Note

By default, the `fluent-bit.conf` is configured for `address 10.0.0.32`. When using Docker Compose, FluentBit will connect to the `ssh-server` service via the Docker network. The configuration uses the IP address which should resolve correctly within the Docker network.

Alternatively, you can modify the `address` in `fluent-bit.conf` to use the service name:

```ini
address            ssh-server
```

### Stop the Demo

```console
docker-compose down
```

### Cleanup

```console
# Remove generated files
rm -rf state/ logs/
```

---

## Manual Setup (Alternative)

If you prefer to run each component separately:

### SSH Server

Do this in a single terminal.

```console
ssh-keygen -f id_ed25519
docker run -it --rm -e PUBLIC_KEY_FILE=/ssh/id_ed25519.pub -v ${PWD}:/ssh -p 2222:2222 -e PASSWORD_ACCESS=true -e USER_PASSWORD=password -e SUDO_ACCESS=true -e USER_NAME=nirving lscr.io/linuxserver/openssh-server:latest
```

### Logger

Do this in a single terminal.

```console
ssh -o StrictHostKeyChecking=no -o UserKnownHostsFile=NUL -i .\id_ed25519 -p 2222 nirving@10.0.0.32
while true; do echo "Your message here" | while IFS= read -r line; do printf '%s %s\n' "$(date +%Y-%m-%d\ %H:%M:%S)" "$line"; done >> ~/app.log; sleep 10; done &
 while true; do echo "ERROR\!" | while IFS= read -r line; do printf '%s %s\n' "$(date +%Y-%m-%d\ %H:%M:%S)" "$line"; done >> ~/error.log; sleep 5; done &
```

### FluentBit

Do this in a single terminal.

```console
docker run -it --rm -v ${PWD}/state:/state -v ${PWD}:/ssh -v ${PWD}/fluent-bit.conf:/fluent-bit/etc/fluent-bit.conf fluentbit-ssh-tailer
```
