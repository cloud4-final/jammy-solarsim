#!/usr/bin/env bash
set -euo pipefail
umask 077

repo_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
install_dir="$HOME/solarsim"
unit_dir="$HOME/.config/systemd/user"
config_dir="$HOME/.config/solarsim"
keys=(binary fleet_test.csv solarsim-fleet.service fleet.env fleet-state.json solarsim-bulk@.service bulk-example.env)
paths=(
  "$install_dir/solarsim"
  "$install_dir/fleet_test.csv"
  "$unit_dir/solarsim-fleet.service"
  "$config_dir/fleet.env"
  "$install_dir/fleet-state.json"
  "$unit_dir/solarsim-bulk@.service"
  "$config_dir/bulk-example.env"
)

usage() {
  printf '%s\n' 'Usage: deploy/install.sh [--allow-dirty] [linux-amd64-binary] | --revert <backup-dir>' >&2
  exit 2
}

replace_file() {
  local source_file=$1 destination=$2 mode=${3:-} staged
  staged=$(mktemp "${destination}.XXXXXX")
  if [[ -n $mode ]]; then
    install -m "$mode" -- "$source_file" "$staged" || { rm -f -- "$staged"; return 1; }
  else
    cp -p -- "$source_file" "$staged" || { rm -f -- "$staged"; return 1; }
  fi
  mv -f -- "$staged" "$destination" || { rm -f -- "$staged"; return 1; }
}

if [[ ${1:-} == --revert ]]; then
  [[ $# == 2 && -f $2/.solarsim-backup ]] || usage
  manifest=$(cat -- "$2/.solarsim-backup")
  for i in "${!keys[@]}"; do
    if [[ -z $manifest && $i -ge 4 ]]; then
      continue
    fi
    source_file="$2/${keys[i]}"
    destination="${paths[i]}"
    if [[ -f $source_file ]]; then
      mkdir -p -- "$(dirname -- "$destination")"
      replace_file "$source_file" "$destination"
    else
      rm -f -- "$destination"
    fi
  done
  printf 'Restored files from %s. Reload the user systemd manager.\n' "$2"
  exit 0
fi

allow_dirty=false
if [[ ${1:-} == --allow-dirty ]]; then
  allow_dirty=true
  shift
fi
[[ $# -le 1 && ${1:-} != -* ]] || usage
binary=${1:-"$repo_dir/dist/solarsim-linux-amd64"}
[[ -f $binary ]] || { printf 'Binary missing. Run make dist first.\n' >&2; exit 1; }

# Downloaded CI artifacts may lack the executable bit. Validate the staged
# copy and install those same bytes.
staged_binary=$(mktemp)
trap 'rm -f -- "${staged_binary:?}"' EXIT
install -m 0755 -- "$binary" "$staged_binary"
if ! build_info=$("$staged_binary" -version); then
  printf '%s\n' 'Cannot read artifact version.' >&2
  exit 1
fi
if [[ $build_info =~ ^solarsim\ version=[^[:space:]]+\ revision=[a-f0-9]+\ modified=(true|false)$ ]]; then
  if [[ ${BASH_REMATCH[1]} == true && $allow_dirty == false ]]; then
    printf '%s\n' 'Refusing dirty binary. Use a clean CI artifact, or pass --allow-dirty for local testing.' >&2
    exit 1
  fi
else
  printf '%s\n' 'Artifact is missing Git build metadata.' >&2
  exit 1
fi

mkdir -p -- "$install_dir/backups" "$unit_dir" "$config_dir"
backup=$(mktemp -d "$install_dir/backups/$(date -u +%Y%m%dT%H%M%SZ).XXXXXX")
for i in "${!keys[@]}"; do
  if [[ -f ${paths[i]} ]]; then
    cp -p -- "${paths[i]}" "$backup/${keys[i]}"
  fi
done
printf '2\n' > "$backup/.solarsim-backup"
printf 'Backup directory: %s\n' "$backup"

replace_file "$staged_binary" "${paths[0]}" 0755
replace_file "$repo_dir/deploy/systemd/solarsim-fleet.service" "${paths[2]}" 0644
if [[ ! -e ${paths[3]} ]]; then
  replace_file "$repo_dir/deploy/fleet.env.example" "${paths[3]}" 0600
fi
replace_file "$repo_dir/deploy/systemd/solarsim-bulk@.service" "${paths[5]}" 0644
if [[ ! -e ${paths[6]} ]]; then
  replace_file "$repo_dir/deploy/bulk.env.example" "${paths[6]}" 0600
fi
printf 'Edit %s before reloading and starting the user service.\n' "${paths[3]}"
