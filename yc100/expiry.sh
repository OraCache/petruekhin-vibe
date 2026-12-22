#!/bin/bash
set -euo pipefail
prefix=$1 deadline=$2 tf=$3 python=$4
[[ $prefix =~ ^ora-[0-9a-f]{8}$ && $deadline =~ ^[0-9]+$ ]]
[[ -f active && ! -f $prefix/verified ]] || exit 0
if [[ ! -e $prefix/stop && ! -e $prefix/rehearse ]] && (( $(date +%s) < deadline )); then exit 0; fi
exec 8>.provision
flock -w 300 8
cmp terraform.tfvars.json "$prefix/vars"
# Recheck under the apply lock: an early timer tick may overlap rehearsal.
mark=verified
if [[ ! -e $prefix/stop ]] && (( $(date +%s) < deadline )); then
  [[ -e $prefix/rehearse ]] || exit 0
  mark=rehearsed
fi
clean=(/usr/bin/env -i HOME="$HOME" PATH=/usr/bin:/bin)
"${clean[@]}" "$tf" destroy -input=false -no-color -auto-approve -lock-timeout=3m
"${clean[@]}" "$python" cloud.py verify
touch "$prefix/$mark"
