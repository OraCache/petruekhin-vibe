#!/bin/bash
set -euo pipefail
prefix=$1 deadline=$2
[[ $prefix =~ ^ora-[0-9a-f]{8}$ && $deadline =~ ^[0-9]+$ ]]
exec 8>.provision
flock -w 30 8
# Leave time for an interrupted apply to persist partial state before expiry.
(( $(date +%s) + 1800 < deadline )) || { echo 'Provisioning window expired' >&2; exit 1; }
[[ -f active && -f $prefix/rehearsed && ! -e $prefix/rehearse && ! -e $prefix/stop && ! -e $prefix/verified ]]
cmp terraform.tfvars.json "$prefix/vars"
# Only the 79-host matrix driver stages a fresh build manifest for this prefix.
sha256sum -c "$prefix/binaries.sha256"
cmp run.plan "$prefix/plan"
systemctl --user is-enabled --quiet "$prefix-expire.timer"
[[ $(systemctl --user show "$prefix-expire.timer" -p SubState --value) == waiting ]]
exec timeout --signal=INT --kill-after=3m 25m terraform apply -input=false -no-color run.plan
