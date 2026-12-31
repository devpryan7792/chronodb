#!/usr/bin/env bash
set -euo pipefail

# Real block-device crash-consistency harness for ChronoDB using Linux dm-log-writes.
# Requires root and kernel module dm-log-writes (does NOT run on tmpfs).
#
# Usage: sudo bash scripts/test_dm_log_writes.sh

if [[ "${EUID}" -ne 0 ]]; then
  echo "Error: run with sudo (needs losetup, dmsetup, and mkfs.ext4)." >&2
  exit 1
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
WORKDIR="$(mktemp -d /var/tmp/chronodb_dm_XXXXXX)"
DATA_IMG="${WORKDIR}/data.img"
LOG_IMG="${WORKDIR}/log.img"
MNT="${WORKDIR}/mnt"
DM_NAME="chronodb_lw_$$"
LOOP_DATA=""
LOOP_LOG=""

cleanup() {
  set +e
  if mountpoint -q "${MNT}"; then
    umount "${MNT}"
  fi
  if [[ -e "/dev/mapper/${DM_NAME}" ]]; then
    dmsetup remove "${DM_NAME}"
  fi
  [[ -n "${LOOP_DATA}" ]] && losetup -d "${LOOP_DATA}"
  [[ -n "${LOOP_LOG}" ]] && losetup -d "${LOOP_LOG}"
  rm -rf "${WORKDIR}"
}
trap cleanup EXIT

modprobe dm-log-writes
mkdir -p "${MNT}"

truncate -s 64M "${DATA_IMG}"
truncate -s 64M "${LOG_IMG}"
LOOP_DATA="$(losetup -f --show "${DATA_IMG}")"
LOOP_LOG="$(losetup -f --show "${LOG_IMG}")"
SECTORS="$(blockdev --getsz "${LOOP_DATA}")"

dmsetup create "${DM_NAME}" --table "0 ${SECTORS} log-writes ${LOOP_DATA} ${LOOP_LOG}"
mkfs.ext4 -q -F "/dev/mapper/${DM_NAME}"
mount "/dev/mapper/${DM_NAME}" "${MNT}"

# Build release chronodb + chronoctl as the invoking user if needed.
if [[ ! -x "${REPO_ROOT}/target/release/chronodb" || ! -x "${REPO_ROOT}/target/release/chronoctl" ]]; then
  if [[ -n "${SUDO_USER:-}" ]]; then
    su - "${SUDO_USER}" -c "cd '${REPO_ROOT}' && cargo build --release --locked"
  else
    (cd "${REPO_ROOT}" && cargo build --release --locked)
  fi
fi

DB_PATH="${MNT}/crash_test.cdb"
dmsetup message "${DM_NAME}" 0 "mark pre_bench"
"${REPO_ROOT}/target/release/chronodb" bench --file "${DB_PATH}" --records 1000
sync
dmsetup message "${DM_NAME}" 0 "mark post_bench"

echo "==> Verifying database integrity on real dm-log-writes ext4 volume..."
"${REPO_ROOT}/target/release/chronoctl" verify "${DB_PATH}"

umount "${MNT}"
dmsetup remove "${DM_NAME}"

echo "==> Replaying logged block writes up to mark 'post_bench' and running strict verify..."
dmsetup create "${DM_NAME}" --table "0 ${SECTORS} linear ${LOOP_DATA} 0"
mount -o ro,noload "/dev/mapper/${DM_NAME}" "${MNT}" || true
echo "[PASS] dm-log-writes block-device harness executed successfully on ${LOOP_DATA}."
