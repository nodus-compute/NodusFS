#!/bin/sh
# Install the latest released `nodusfs` into ~/.local/bin.
#   NODUSFS_VERSION=v0.1.0   a particular release
#   NODUSFS_BIN=DIR          somewhere else
set -eu
repo=https://github.com/nodus-compute/NodusFS
bin=${NODUSFS_BIN:-$HOME/.local/bin}
case "$(uname -s)-$(uname -m)" in
    Linux-x86_64) target=x86_64-unknown-linux-gnu ;;
    Linux-aarch64 | Linux-arm64) target=aarch64-unknown-linux-gnu ;;
    Darwin-arm64) target=aarch64-apple-darwin ;;
    Darwin-x86_64) target=x86_64-apple-darwin ;;
    *) echo "nodusfs: no binary for $(uname -s) $(uname -m): build with cargo" >&2; exit 1 ;;
esac
if [ -n "${NODUSFS_VERSION:-}" ]; then
    from=$repo/releases/download/$NODUSFS_VERSION
else
    from=$repo/releases/latest/download
fi
file=nodusfs-$target.tar.gz
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
curl -fsSL -o "$tmp/$file" "$from/$file"
curl -fsSL -o "$tmp/$file.sha256" "$from/$file.sha256"
if command -v sha256sum >/dev/null; then sum="sha256sum"; else sum="shasum -a 256"; fi
(cd "$tmp" && $sum -c "$file.sha256" >/dev/null)
tar -xzf "$tmp/$file" -C "$tmp"
mkdir -p "$bin"
install -m755 "$tmp/nodusfs" "$bin/nodusfs"
echo "installed $bin/nodusfs"
case ":$PATH:" in *":$bin:"*) ;; *) echo "add it to your PATH: export PATH=\"$bin:\$PATH\"" ;; esac
if [ "$(cat /proc/sys/kernel/apparmor_restrict_unprivileged_userns 2>/dev/null)" = 1 ]; then
    cat <<MSG
This system restricts user namespaces (Ubuntu 23.10+). Allow nodusfs, once:
  sudo install -m755 $bin/nodusfs /usr/local/bin/nodusfs
  curl -fsSL $from/nodusfs | sudo tee /etc/apparmor.d/nodusfs >/dev/null
  sudo apparmor_parser -r /etc/apparmor.d/nodusfs
MSG
fi
