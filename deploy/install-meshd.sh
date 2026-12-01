#!/usr/bin/env bash
# Install an optional host service. Re-running picks up changed limits/binary.
set -euo pipefail
deploy=$(cd "$(dirname "$0")" && pwd)
mode=system
if [[ ${1:-} == --user ]]; then mode=user; shift; fi
if [[ $# -lt 2 || $# -gt 3 ]]; then
    echo "usage: $0 [--user] SIGNED_ROSTER DOMAIN_PUBLIC_HEX [MESHD_BINARY]" >&2
    exit 2
fi
roster=$1 pubkey=$2 binary=${3:-}
owner=${MESH_USER:-${SUDO_USER:-$(id -un)}}
if [[ $mode == user ]]; then
    config_dir=${XDG_CONFIG_HOME:-$HOME/.config}/mesh-core
    state=${XDG_STATE_HOME:-$HOME/.local/state}/mesh-core
    socket=${XDG_RUNTIME_DIR:?}/mesh-core/core.sock
    units=${XDG_CONFIG_HOME:-$HOME/.config}/systemd/user
    dest=$HOME/.local/bin/meshd
    template=$deploy/mesh-core-meshd.user.service.in
    ctl=(systemctl --user)
else
    config_dir=/etc/mesh-core
    state=/var/lib/mesh-core-meshd
    socket=/run/mesh-core-$owner/core.sock
    units=/etc/systemd/system
    dest=/usr/local/bin/meshd
    template=$deploy/mesh-core-meshd.service.in
    ctl=(systemctl)
    if systemctl is-active --quiet mesh-core.service; then
        echo 'mesh-core.service currently owns the socket. Schedule the switch before installing meshd.' >&2
        exit 1
    fi
fi
if [[ -z $binary ]]; then
    binary=$deploy/meshd
    if [[ ! -x $binary ]]; then
        root=$(cd "$deploy/.." && pwd)
        target=${CARGO_TARGET_DIR:-$root/target}
        CARGO_BUILD_JOBS=${CARGO_BUILD_JOBS:-2} cargo build --manifest-path "$root/Cargo.toml" --target-dir "$target" --release --locked --features service --bin meshd
        binary=$target/release/meshd
    fi
fi
unit=mesh-core-meshd.service
config=$config_dir/meshd.toml
temp=$(mktemp -d)
trap 'rm -rf -- "$temp"' EXIT
install -d "$units/$unit.d" "$(dirname "$dest")" "$config_dir"
install -d -m 700 "$state"
if [[ $mode == system ]]; then chown "$owner" "$state"; fi
if [[ ! -e $config ]]; then
    "$binary" init-config "$roster" "$pubkey" "$socket" "$state" > "$temp/config"
    install -m 644 "$temp/config" "$config"
fi
"$binary" unit-limits "$config" > "$temp/limits"
while IFS= read -r line; do
    line=${line//@USER@/$owner}
    line=${line//@BINARY@/$dest}
    printf '%s\n' "${line//@CONFIG@/$config}"
done < "$template" > "$temp/unit"
changed=false
for item in binary unit limits; do
    case $item in
        binary) source=$binary output=$dest perm=755 ;;
        unit) source=$temp/unit output=$units/$unit perm=644 ;;
        limits) source=$temp/limits output=$units/$unit.d/limits.conf perm=644 ;;
    esac
    if ! cmp -s "$source" "$output"; then
        staging=$(mktemp "$output.XXXXXX")
        install -m "$perm" "$source" "$staging"
        mv -f "$staging" "$output"
        changed=true
    fi
done
"${ctl[@]}" daemon-reload
if $changed && "${ctl[@]}" is-active --quiet "$unit"; then "${ctl[@]}" restart "$unit"; fi
"${ctl[@]}" enable --now "$unit"
