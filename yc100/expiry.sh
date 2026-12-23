#!/bin/bash
set -euo pipefail
prefix=$1 deadline=$2 tf=$3 python=$4
[[ $prefix =~ ^ora-[0-9a-f]{8}$ && $deadline =~ ^[0-9]+$ ]]
[[ -f active && ! -f $prefix/verified ]] || exit 0
# In ask mode the lease and runtime cap request a decision, not permission to destroy.
# Empty rehearsal and an explicit manual stop do not require a second confirmation.
if [[ ${5:-} == ask && ! -e $prefix/stop && ! -e $prefix/rehearse && ! -e $prefix/closing ]]; then
  cmp terraform.tfvars.json "$prefix/vars"
  now=$(date +%s)
  last=$(stat -c %Y "$prefix/lease")
  if [[ -e $prefix/finished || -e $prefix/asked ]] || (( now >= last + 1200 || now >= deadline - 720 )); then
    answer=$("$python" "$prefix/decision.py" "$prefix")
    [[ $answer == expired && ! -e $prefix/keep ]] || exit 0
    touch "$prefix/closing"
  else
    # Do not let a clock change between the two checks bypass the gate.
    guarded=yes
  fi
fi
# Only the diagnostic driver opts into a renewable lease. Never move the hard deadline.
if [[ -f $prefix/lease ]]; then
  now=$(date +%s)
  last=$(stat -c %Y "$prefix/lease")
  if (( now < last + 1200 && now < deadline )) && [[ ! -e $prefix/stop && ! -e $prefix/rehearse && ! -e $prefix/closing ]]; then
    # Count completed work, not repeated "Still creating" lines or failed SSH attempts.
    count=$(grep -hEc 'Creation complete|^(ok|changed): ' "$prefix"/{apply,deploy}.log 2>/dev/null | awk '{n+=$1} END{print n+0}' || :)
    prev=0
    if [[ -s $prefix/progress ]]; then read -r prev <"$prefix/progress"; fi
    if [[ $count =~ ^[0-9]+$ ]] && (( count > prev )); then
      printf '%s\n' "$count" >"$prefix/progress"
      touch "$prefix/lease"
    fi
    exit 0
  fi
  [[ ${guarded:-} != yes ]] || exit 0
  if [[ -e $prefix/closing ]] || (( now >= last + 1200 || now >= deadline )); then
    touch "$prefix/closing"
    deadline=0
  fi
fi
if [[ ! -e $prefix/stop && ! -e $prefix/rehearse ]] && (( $(date +%s) < deadline )); then exit 0; fi
exec 8>.provision
flock -w 300 8
cmp terraform.tfvars.json "$prefix/vars"
if [[ ${5:-} == ask && ! -e $prefix/stop && ! -e $prefix/rehearse && ! -e $prefix/destroying ]]; then
  [[ $("$python" "$prefix/decision.py" "$prefix") == expired && ! -e $prefix/keep ]] || exit 0
  touch "$prefix/destroying"
fi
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