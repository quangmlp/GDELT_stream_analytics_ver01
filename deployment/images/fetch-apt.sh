#!/bin/bash
# Download only versions/hashes selected by frozen, signature-verified APT indexes.
set -euo pipefail

parse_plan() {
    local uri filename size checksum
    while read -r uri filename size checksum; do
        [[ ${uri:0:1} == "'" ]] || continue
        [[ ${uri: -1} == "'" ]] || return 1
        uri=${uri:1:-1}
        case "$uri" in /build/inputs/*|file:/build/inputs/*) continue ;; esac
        [[ "$uri" == "${snapshot}pool/"* ]] || { echo 'Unfrozen APT URL' >&2; return 1; }
        [[ "$filename" =~ ^[A-Za-z0-9_+:%~-][A-Za-z0-9_.+:%~-]*\.deb$ ]] || return 1
        [[ "$checksum" =~ ^SHA256:[0-9a-f]{64}$ ]] || { echo 'APT SHA-256 required' >&2; return 1; }
        printf '%s\t%s\t%s\n' "$uri" "$filename" "$checksum"
    done
}

if [[ ${1:-} == --check-plan ]]; then
    snapshot=$2
    parse_plan
    exit
fi

snapshot=$1; shift
[[ "$snapshot" =~ ^https://snapshot\.ubuntu\.com/ubuntu/[0-9]{8}T[0-9]{6}Z/$ ]] || exit 2
mkdir -p /opt/a1 /var/cache/apt/archives/partial
# --no-download needs even explicitly supplied local DEBs in the archive cache.
for input in "$@"; do
    if [[ "$input" == /build/inputs/*.deb && -f "$input" ]]; then
        cp "$input" "/var/cache/apt/archives/$(basename "$input")"
    fi
done
apt-get -o Acquire::ForceHash=SHA256 --print-uris --download-only --no-install-recommends -y install "$@" > /opt/a1/os-download-plan.txt
parse_plan < /opt/a1/os-download-plan.txt > /tmp/a1-downloads.tsv

download() {
    local uri=$1 filename=$2 checksum=$3
    local mirror="https://archive.ubuntu.com/ubuntu/${uri#"$snapshot"}"
    local target="/var/cache/apt/archives/$filename"
    /usr/lib/apt/apt-helper -o Acquire::https::CaInfo=/tmp/a1-ca.pem \
        download-file "$mirror" "$target" "$checksum" || \
    /usr/lib/apt/apt-helper -o Acquire::https::CaInfo=/tmp/a1-ca.pem \
        download-file "$uri" "$target" "$checksum"
}

pids=()
while IFS=$'\t' read -r uri filename checksum; do
    download "$uri" "$filename" "$checksum" &
    pids+=("$!")
    if [[ ${#pids[@]} == 4 ]]; then
        for pid in "${pids[@]}"; do wait "$pid"; done
        pids=()
    fi
done < /tmp/a1-downloads.tsv
for pid in "${pids[@]}"; do wait "$pid"; done
DEBIAN_FRONTEND=noninteractive apt-get --no-download -y --no-install-recommends install "$@"
