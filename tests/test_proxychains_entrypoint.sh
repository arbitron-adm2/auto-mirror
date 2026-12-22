#!/bin/sh
set -eu

ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
TMPDIR=$(mktemp -d)
trap 'rm -r "$TMPDIR"' EXIT
CONFIG_PATH="$TMPDIR/proxychains.conf"
RUNNER_PATH=$PATH

if ! command -v proxychains4 >/dev/null 2>&1; then
    mkdir -p "$TMPDIR/bin"
    cat > "$TMPDIR/bin/proxychains4" <<'PROXYCHAINS'
#!/bin/sh
set -eu
test "$1" = "-f"
test -f "$2"
shift 2
exec "$@"
PROXYCHAINS
    chmod +x "$TMPDIR/bin/proxychains4"
    RUNNER_PATH="$TMPDIR/bin:$PATH"
fi

# Disabled mode passes through directly without touching config
PROXYCHAINS_ENABLED=0 "$ROOT/docker-entrypoint.sh" /bin/true

# Enabled mode resolves hostname to IPv4 and writes 0600 config
PATH="$RUNNER_PATH" \
PROXYCHAINS_ENABLED=1 \
PROXYCHAINS_CONFIG_PATH="$CONFIG_PATH" \
OUTBOUND_PROXY_URL='http://proxy-user:proxy-pass@localhost:18080' \
"$ROOT/docker-entrypoint.sh" /bin/true >/dev/null 2>&1

python3 - "$CONFIG_PATH" <<'PYTHON'
from ipaddress import IPv4Address
import os
import sys

lines = open(sys.argv[1], encoding="utf-8").read().splitlines()
proxy_line = lines[lines.index("[ProxyList]") + 1].split()
assert proxy_line[0] == "http"
assert IPv4Address(proxy_line[1]).version == 4
assert proxy_line[2] == "18080"
assert proxy_line[3] == "proxy-user"
assert proxy_line[4] == "proxy-pass"
assert os.stat(sys.argv[1]).st_mode & 0o777 == 0o600
PYTHON
