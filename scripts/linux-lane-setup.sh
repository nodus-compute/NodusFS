#!/bin/bash
# NodusFS linux-lane VM setup (scratch, not part of the repo commit).
# Runs INSIDE the colima VM as the lima user with passwordless sudo.
set -euo pipefail

echo "===== VM environment inventory ====="
whoami; uname -a; lsb_release -ds 2>/dev/null || cat /etc/os-release | head -2
echo "kernel: $(uname -r)"
echo "vcpu: $(nproc)"; free -h | head -2
echo "root fs:"; findmnt -n -o SOURCE,FSTYPE,SIZE / || df -h /
echo "tmp fs:"; findmnt -n -o SOURCE,FSTYPE /tmp || echo "/tmp not a separate mount"
echo "sudo: $(sudo -n true 2>&1 && echo passwordless-yes || echo no)"
echo "/dev/fuse: $(ls -l /dev/fuse 2>&1 || true)"
echo "overlay in /proc/filesystems: $(grep -c overlay /proc/filesystems || true)"
echo "fuse in /proc/filesystems: $(grep -c fuse /proc/filesystems || true)"
echo "ambient inside VM at setup: $(cat /proc/loadavg)"

echo "===== apt packages ====="
sudo apt-get update -qq
sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -qq build-essential e2fsprogs fuse3 sqlite3 curl git ca-certificates >/dev/null
echo "apt done"

echo "===== fuse ====="
sudo modprobe fuse || true
ls -l /dev/fuse || echo "NO /dev/fuse after modprobe"

echo "===== ext4 seam (/mnt/ext4, dedicated loop image) ====="
sudo mkdir -p /mnt/ext4 /var/ext4disk
if ! findmnt -n /mnt/ext4 >/dev/null; then
  sudo truncate -s 8G /var/ext4disk/ext4.img
  sudo mkfs.ext4 -q -F -L nodusfs-ext4 /var/ext4disk/ext4.img
  sudo mount -o loop /var/ext4disk/ext4.img /mnt/ext4
fi
findmnt -n -o SOURCE,FSTYPE,SIZE /mnt/ext4
sudo chown "$(id -u):$(id -g)" /mnt/ext4
touch /mnt/ext4/.write-test && rm /mnt/ext4/.write-test && echo "ext4 writable as $(whoami)"

echo "===== overlayfs seam (/mnt/overlay, lower on root ext4) ====="
sudo mkdir -p /var/ovl/lower /var/ovl/upper /var/ovl/work /mnt/overlay
sudo cp -r /etc /var/ovl/lower/etc 2>/dev/null || true
if ! findmnt -n /mnt/overlay >/dev/null; then
  sudo mount -t overlay overlay -o lowerdir=/var/ovl/lower,upperdir=/var/ovl/upper,workdir=/var/ovl/work /mnt/overlay
fi
findmnt -n -o SOURCE,FSTYPE /mnt/overlay
sudo chown "$(id -u):$(id -g)" /mnt/overlay
touch /mnt/overlay/.write-test && rm /mnt/overlay/.write-test && echo "overlay writable as $(whoami)"

echo "===== rust toolchain ====="
if [ ! -x "$HOME/.cargo/bin/cargo" ]; then
  curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --profile minimal --default-toolchain stable >/dev/null 2>&1
fi
export PATH="$HOME/.cargo/bin:$PATH"
rustc --version; cargo --version

echo "===== repo clone at the eval head ====="
if [ ! -d "$HOME/nodus-fs/.git" ]; then
  git clone -q https://github.com/pvarshh/nodus-fs "$HOME/nodus-fs"
fi
cd "$HOME/nodus-fs"
git fetch -q origin eval/nodusfs-eval 2>/dev/null || true
git checkout -q 912a3fef88b475ab84b916693ccb6cd93925beb4 2>/dev/null || git checkout -q eval/nodusfs-eval
git log --oneline -1

echo "===== cargo release build (nodusfs-eval) ====="
cargo build --release --bin nodusfs-eval 2>&1 | tail -3
ls -la target/release/nodusfs-eval

echo "===== juicefs + FUSE mount ====="
if [ -e /dev/fuse ]; then
  JUICEFS_VERSION=1.4.2
  mkdir -p "$HOME/bin"
  if [ ! -x "$HOME/bin/juicefs" ]; then
    curl -sL "https://github.com/juicedata/juicefs/releases/download/v${JUICEFS_VERSION}/juicefs-${JUICEFS_VERSION}-linux-arm64.tar.gz" | tar xz -C "$HOME/bin" juicefs
  fi
  "$HOME/bin/juicefs" --version
  sudo mkdir -p /var/jfsdata /var/jfsmeta /mnt/juicefs
  if ! findmnt -n /mnt/juicefs >/dev/null; then
    sudo "$HOME/bin/juicefs" format --storage file --bucket /var/jfsdata "sqlite3:///var/jfsmeta/jfs.db" nodusfs-lane 2>&1 | tail -5
    sudo "$HOME/bin/juicefs" mount "sqlite3:///var/jfsmeta/jfs.db" /mnt/juicefs --allow-other --daemon 2>&1 | tail -5
  fi
  findmnt -n -o SOURCE,FSTYPE /mnt/juicefs || echo "JUICEFS MOUNT MISSING"
  sudo chown "$(id -u):$(id -g)" /mnt/juicefs 2>/dev/null || true
  touch /mnt/juicefs/.write-test && rm /mnt/juicefs/.write-test && echo "juicefs writable as $(whoami)" || echo "JUICEFS NOT WRITABLE AS USER"
else
  echo "NO /dev/fuse: juicefs row stays an honest gap"
fi

echo "===== final VM state ====="
findmnt -n -o TARGET,FSTYPE,SIZE,SOURCE | grep -E 'ext4|overlay|juicefs' || true
echo "ambient inside VM after setup: $(cat /proc/loadavg)"
echo "SETUP COMPLETE"
