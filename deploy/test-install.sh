#!/usr/bin/env bash
set -euo pipefail

binary=${1:?Usage: deploy/test-install.sh <solarsim-binary>}
deploy_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
scratch=$(mktemp -d)
trap 'rm -rf -- "${scratch:?}"' EXIT
export HOME="$scratch/home"
mkdir -p -- "$HOME"
install_dir="$HOME/solarsim"
unit_dir="$HOME/.config/systemd/user"
config_dir="$HOME/.config/solarsim"
installer="$deploy_dir/install.sh"

backup_from() {
  sed -n 's/^Backup directory: //p' <<< "$1"
}

first=$("$installer" "$binary")
cmp -- "$binary" "$install_dir/solarsim"
cmp -- "$deploy_dir/bulk.env.example" "$config_dir/bulk-example.env"
[[ ! -e $install_dir/fleet_test.csv ]]
"$installer" --revert "$(backup_from "$first")"
for path in "$install_dir/solarsim" "$unit_dir/solarsim-fleet.service" \
  "$unit_dir/solarsim-bulk@.service" "$config_dir/fleet.env" "$config_dir/bulk-example.env"; do
  [[ ! -e $path ]]
done

paths=(
  "$install_dir/solarsim" "$install_dir/fleet_test.csv" "$install_dir/fleet-state.json"
  "$unit_dir/solarsim-fleet.service" "$unit_dir/solarsim-bulk@.service"
  "$config_dir/fleet.env" "$config_dir/bulk-example.env"
)
for i in "${!paths[@]}"; do
  printf 'old %s\n' "$i" > "$scratch/old-$i"
  cp -p -- "$scratch/old-$i" "${paths[i]}"
done
update=$("$installer" "$binary")
cmp -- "$binary" "$install_dir/solarsim"
cmp -- "$deploy_dir/systemd/solarsim-fleet.service" "$unit_dir/solarsim-fleet.service"
cmp -- "$deploy_dir/systemd/solarsim-bulk@.service" "$unit_dir/solarsim-bulk@.service"
for i in 1 2 5 6; do
  cmp -- "$scratch/old-$i" "${paths[i]}"
done
printf 'state written after installation\n' > "$install_dir/fleet-state.json"
"$installer" --revert "$(backup_from "$update")"
for i in "${!paths[@]}"; do
  cmp -- "$scratch/old-$i" "${paths[i]}"
done

dirty="$scratch/dirty"
printf '%s\n' '#!/bin/sh' 'echo "solarsim version=test revision=abcd modified=true"' > "$dirty"
if "$installer" "$dirty" > "$scratch/dirty.log" 2>&1; then
  printf '%s\n' 'Dirty artifact unexpectedly accepted' >&2
  exit 1
fi
grep -q 'dirty binary' "$scratch/dirty.log"
cmp -- "$scratch/old-0" "$install_dir/solarsim"
"$installer" --allow-dirty "$dirty"
cmp -- "$dirty" "$install_dir/solarsim"
printf '%s\n' 'Install, revert and dirty artifact checks passed'
