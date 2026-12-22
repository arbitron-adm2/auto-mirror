#!/bin/sh
set -eu

if [ "${PROXYCHAINS_ENABLED:-0}" != "1" ]; then
    exec "$@"
fi

CONFIG_FILE="${PROXYCHAINS_CONFIG_PATH:-/etc/proxychains4.conf}"

umask 077
python3 - "$CONFIG_FILE" <<'PYTHON'
import os
import socket
import sys
from urllib.parse import unquote, urlsplit


def fail(message: str) -> None:
    print(f"OUTBOUND_PROXY_URL is invalid: {message}", file=sys.stderr)
    raise SystemExit(1)


value = os.environ.get("OUTBOUND_PROXY_URL", "").strip()
if not value:
    fail("required when PROXYCHAINS_ENABLED=1")

try:
    parsed = urlsplit(value)
    port = parsed.port
except ValueError:
    fail("must include a valid port")

scheme_map = {"http": "http", "socks5": "socks5", "socks5h": "socks5"}
proxy_type = scheme_map.get((parsed.scheme or "").lower())
if not proxy_type:
    fail("scheme must be http or socks5")
if not parsed.hostname:
    fail("must include a hostname")
if not port or not (1 <= port <= 65535):
    fail("must include a valid port")
if parsed.path or parsed.query or parsed.fragment:
    fail("must not include a path, query, or fragment")

creds = ""
if parsed.username is not None or parsed.password is not None:
    if parsed.username is None or parsed.password is None:
        fail("must include both username and password when authenticating")
    username = unquote(parsed.username)
    password = unquote(parsed.password)
    if any(char.isspace() or char == "#" for char in username + password):
        fail("credentials contain unsupported characters")
    creds = f" {username} {password}"

try:
    proxy_ip = next(
        result[4][0]
        for result in socket.getaddrinfo(
            parsed.hostname,
            port,
            family=socket.AF_INET,
            type=socket.SOCK_STREAM,
        )
        if result[0] == socket.AF_INET
    )
except (OSError, StopIteration):
    fail("could not resolve proxy hostname")

config_path = sys.argv[1]
with open(config_path, "w", encoding="utf-8") as config:
    config.write(
        """strict_chain
quiet_mode
proxy_dns
tcp_read_time_out 15000
tcp_connect_time_out 8000
localnet 127.0.0.0/255.0.0.0
localnet 10.0.0.0/255.0.0.0
localnet 172.16.0.0/255.240.0.0
localnet 172.18.0.0/255.255.0.0
localnet 192.168.0.0/255.255.0.0
[ProxyList]
"""
    )
    config.write(f"{proxy_type} {proxy_ip} {port}{creds}\n")
PYTHON
chmod 600 "$CONFIG_FILE"

exec proxychains4 -f "$CONFIG_FILE" "$@"
