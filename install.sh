#!/bin/bash
# Builds Undergrid and runs the agent as a service. Later versions come with 'undergrid node update'.
# Options are passed to the agent, e.g. ./install.sh --port 7070 --bind 127.0.0.1
set -euo pipefail
cd "$(dirname "$0")"

fail() {
    echo "$1" >&2
    exit 1
}

has() {
    command -v "$1" > /dev/null
}

install_packages() {
    if has apt-get; then
        sudo apt-get update
        sudo apt-get install -y protobuf-compiler build-essential openssl curl
    elif has dnf; then
        sudo dnf install -y protobuf-compiler protobuf-devel gcc openssl curl
    elif has pacman; then
        sudo pacman -S --needed --noconfirm protobuf base-devel openssl curl
    else
        fail "Install protoc, a C compiler, openssl and curl first"
    fi
}

[ "$EUID" -ne 0 ] || fail "Run this as your own user, it asks for sudo when needed"
[ -d /run/systemd/system ] || fail "This needs systemd. On WSL, set systemd=true under [boot] in /etc/wsl.conf and run 'wsl --shutdown'"
has cargo || fail "Install Rust first: https://rustup.rs"
has docker || fail "Install Docker first: https://docs.docker.com/engine/install"
has protoc && has cc && has openssl && has curl || install_packages
docker compose version > /dev/null 2>&1 || fail "Install the Docker Compose plugin first"
docker info > /dev/null 2>&1 || fail "Docker is not running, or $USER may not use it"

service=/etc/systemd/system/undergrid.service
if [ $# -eq 0 ] && [ -f "$service" ]; then
    # Keep the options of the last install
    read -ra options <<< "$(sed -n 's/^ExecStart=[^ ]*//p' "$service")"
    set -- "${options[@]}"
fi

# Own changes must not look like the release of this commit
UNDERGRID_VERSION=$(git describe --always --dirty --abbrev=12 --exclude '*' 2> /dev/null || echo dev)
export UNDERGRID_VERSION
cargo build --release --locked -p agent -p cli
# Finds wrong options before they end up in the service
target/release/agent "$@" --help > /dev/null

token=$HOME/.undergrid/token
new_token=
if [ ! -s "$token" ]; then
    mkdir -p "$HOME/.undergrid"
    (umask 077 && openssl rand -hex 32 > "$token")
    new_token=1
fi

# Without its address the agent would only use this machine
wait_for_tailscale=
if [[ " $* " != *" --bind"* ]] && has tailscale; then
    tailscale ip -4 > /dev/null || fail "Run 'sudo tailscale up' first, or add --bind 127.0.0.1"
    wait_for_tailscale="ExecStartPre=/bin/sh -c 'until tailscale ip -4; do sleep 2; done'"
fi

# Owned by the user so that the agent can update itself
bin=$HOME/.undergrid/bin
mkdir -p "$bin/current"
rm -rf "$bin/next" "$bin/trial"
install -m 755 target/release/agent target/release/cli "$bin/current"
sudo install -m 755 bootloader.sh /usr/local/bin/undergrid-agent
sudo ln -sf "$bin/current/cli" /usr/local/bin/undergrid
sudo tee "$service" > /dev/null << UNIT
[Unit]
Description=Undergrid node
Wants=network-online.target
After=network-online.target docker.service tailscaled.service

[Service]
User=$USER
$wait_for_tailscale
ExecStart=/usr/local/bin/undergrid-agent $*
Restart=always
RestartSec=5
TimeoutStartSec=infinity

[Install]
WantedBy=multi-user.target
UNIT
sudo systemctl daemon-reload
sudo systemctl enable --quiet undergrid
sudo systemctl restart undergrid

sleep 3
if ! systemctl is-active --quiet undergrid; then
    journalctl -u undergrid -n 20 --no-pager
    fail "The agent did not start"
fi
echo "Undergrid is running. See its logs with: journalctl -u undergrid -f"
if [ -n "$new_token" ]; then
    echo "Created a new cluster token. Copy $token to your other machines before you install there"
fi
