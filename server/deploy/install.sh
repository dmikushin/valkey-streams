#!/bin/sh
# Install or upgrade valkey-streams as a systemd service. Run as root on the
# target, from a directory holding the files of server/deploy and a bin/ with
# the static valkey-server and valkey-cli (server/utils/build-static.sh output):
#
#   sudo ./install.sh
#
# Layout:
#   /opt/valkey-streams/bin/        valkey-server (+ check-aof/check-rdb links), valkey-cli,
#                                   valkey-streams-ctl (readiness check, AOF rewrite)
#   /etc/valkey-streams/            valkey-streams.conf, auth.conf (requirepass)
#   /var/lib/valkey-streams/        data: the AOF directory
#   /run/valkey-streams/valkey.sock unix socket; TCP 127.0.0.1:6390
#   valkey-streams.service          runs as the valkey-streams system user;
#                                   start returns once the server answers
#   valkey-streams-aofrw.timer      daily explicit AOF rewrite
#                                   (valkey-streams-aofrw.service)
#
# The password is generated once and kept across upgrades; read it with
#   sudo cat /etc/valkey-streams/auth.conf

set -eu
here=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
unit=valkey-streams.service
port=$(awk '$1 == "port" {print $2}' "$here/valkey-streams.conf")

[ "$(id -u)" = 0 ] || { echo "run as root" >&2; exit 1; }
"$here/bin/valkey-server" --version >/dev/null

# Refuse to start on a port that something other than this service holds.
if ! systemctl is-active --quiet "$unit" && ss -ltnH "sport = :$port" | grep -q .; then
    echo "port $port is already in use by another process:" >&2
    ss -ltnp "sport = :$port" >&2
    exit 1
fi

getent passwd valkey-streams >/dev/null ||
    useradd --system --user-group --no-create-home --home-dir /var/lib/valkey-streams \
        --shell /usr/sbin/nologin valkey-streams

# Replace programs by rename, so a running copy keeps its file.
install_prog() {
    install -m 0755 "$1" "/opt/valkey-streams/bin/$2.new"
    mv -f "/opt/valkey-streams/bin/$2.new" "/opt/valkey-streams/bin/$2"
}
install -d -m 0755 /opt/valkey-streams /opt/valkey-streams/bin
install_prog "$here/bin/valkey-server" valkey-server
install_prog "$here/bin/valkey-cli" valkey-cli
install_prog "$here/valkey-streams-ctl" valkey-streams-ctl
ln -sf valkey-server /opt/valkey-streams/bin/valkey-check-aof
ln -sf valkey-server /opt/valkey-streams/bin/valkey-check-rdb

install -d -m 0750 -o root -g valkey-streams /etc/valkey-streams
install -m 0640 -o root -g valkey-streams "$here/valkey-streams.conf" /etc/valkey-streams/valkey-streams.conf
if [ ! -f /etc/valkey-streams/auth.conf ]; then
    umask 077
    pass=$(head -c 32 /dev/urandom | od -An -tx1 | tr -d ' \n')
    printf 'requirepass %s\n' "$pass" > /etc/valkey-streams/auth.conf
    chown root:valkey-streams /etc/valkey-streams/auth.conf
    chmod 0640 /etc/valkey-streams/auth.conf
fi

for f in valkey-streams.service valkey-streams-aofrw.service valkey-streams-aofrw.timer; do
    install -m 0644 "$here/$f" "/etc/systemd/system/$f"
done
systemctl daemon-reload
systemctl enable "$unit" valkey-streams-aofrw.timer
# Returns once ExecStartPost has seen the server answer.
systemctl restart "$unit"
systemctl restart valkey-streams-aofrw.timer
systemctl is-active "$unit" valkey-streams-aofrw.timer
