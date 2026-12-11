#!/usr/bin/env bash
set -euo pipefail

if [[ $# -ne 4 ]]; then
  echo 'usage: check-linux-live-runtime.sh AGENTD RUNTIME MODEL SECRET_NAME' >&2
  exit 2
fi
binary=$1 runtime=$2 model=$3 secret_name=$4
case "$runtime:$secret_name" in
  codex:OPENAI_API_KEY | pi:OPENAI_API_KEY | claude:ANTHROPIC_API_KEY | opencode:OPENCODE_API_KEY) ;;
  *) echo 'Invalid Tier-1 runtime and credential mapping' >&2; exit 2 ;;
esac

api_key=${RUNTIME_API_KEY:-}
unset RUNTIME_API_KEY OPENAI_API_KEY ANTHROPIC_API_KEY OPENCODE_API_KEY
umask 077
scratch=$(mktemp -d "${RUNNER_TEMP:-$HOME}/agentd-live.XXXXXXXX")
export HOME="$scratch/home"
export XDG_CONFIG_HOME="$HOME/.config" XDG_DATA_HOME="$HOME/.local/share" XDG_CACHE_HOME="$HOME/.cache"
mkdir -p "$HOME" "$scratch/work"

daemon_pid=''
cli_version=''
state=''
failure_code=''
cursor=''
records=0
binary_probe=failed
inference=skipped
replay=skipped
shutdown=skipped
detail='CLI version or binary probe failed'
os=$(sed -n 's/^PRETTY_NAME="\(.*\)"$/\1/p' /etc/os-release)
kernel=$(uname -srmo)

stop_daemon() {
  kill -TERM "$daemon_pid" 2>/dev/null || true
  for ((i=0; i<60; i++)); do
    if ! kill -0 "$daemon_pid" 2>/dev/null; then
      local exit_code=0
      wait "$daemon_pid" || exit_code=$?
      daemon_pid=''
      return "$exit_code"
    fi
    sleep 0.25
  done
  kill -KILL "$daemon_pid" 2>/dev/null || true
  wait "$daemon_pid" 2>/dev/null || true
  daemon_pid=''
  return 1
}

finish() {
  local exit_code=$?
  if [[ -n "$daemon_pid" ]]; then
    if stop_daemon; then
      shutdown=passed
    else
      shutdown=failed
      exit_code=1
    fi
  fi
  local report
  report=$(jq -n --arg runtime "$runtime" --arg os "$os" --arg kernel "$kernel" --arg version "$cli_version" \
    --arg probe "$binary_probe" --arg inference "$inference" --arg model "$model" --arg state "$state" \
    --arg failure "$failure_code" --arg replay "$replay" --arg cursor "$cursor" --argjson records "$records" \
    --arg shutdown "$shutdown" --arg detail "$detail" \
    '{runtime:$runtime, os:$os, kernel:$kernel, cli_version:$version, binary_probe:$probe,
      inference:$inference, model:$model, run_state:$state, failure_code:$failure,
      replay:$replay, after_seq:$cursor, records:$records, shutdown:$shutdown, detail:$detail}')
  printf '%s\n' "$report"
  if [[ -n "${GITHUB_STEP_SUMMARY:-}" ]]; then
    printf '### Linux Tier-1 / %s\n\n~~~json\n%s\n~~~\n' "$runtime" "$report" >> "$GITHUB_STEP_SUMMARY"
  fi
  rm -rf -- "$scratch"
  exit "$exit_code"
}
trap finish EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

cli_version=$(timeout 15s "$runtime" --version)
printf 'OS: %s\nKernel: %s\nCLI: %s\n' "$os" "$kernel" "$cli_version"
timeout 30s "$binary" --profile linux-live --json runtime list --level local > "$scratch/probe.json"
jq -e --arg runtime "$runtime" \
  'any(.[]; .runtime_id == $runtime and .installed == true and ((.version // "") | length > 0))' \
  "$scratch/probe.json" >/dev/null
binary_probe=passed

if [[ -z "$api_key" ]]; then
  detail="Real inference skipped because $secret_name is unset"
  exit 0
fi

inference=failed
detail='Authenticated daemon failed to become ready'
agentd=("$binary" --profile linux-live --addr auto --json)
(
  export "$secret_name=$api_key"
  exec "${agentd[@]}" daemon run --local --listen auto --local-auth
) > "$scratch/daemon.log" 2>&1 &
daemon_pid=$!
unset api_key

for ((i=0; i<40; i++)); do
  kill -0 "$daemon_pid" 2>/dev/null || exit 1
  if timeout 2s "${agentd[@]}" status > "$scratch/daemon.json" 2>/dev/null; then
    break
  fi
  sleep 0.25
done
jq -e '.machine.profile_name == "linux-live" and .local_auth_enabled == true' "$scratch/daemon.json" >/dev/null

detail='Run did not complete successfully with assistant output'
run_id=linux-live-smoke
run_exit=0
timeout --kill-after=5s 3m "${agentd[@]}" run --runtime "$runtime" --model "$model" \
  --run-id "$run_id" --workdir "$scratch/work" --close-after-turn --idle-timeout 90 \
  'Reply with AGENTD_LINUX_OK. Do not use tools.' > "$scratch/run.jsonl" 2> "$scratch/run.log" || run_exit=$?

for ((i=0; i<40; i++)); do
  timeout 5s "${agentd[@]}" status "$run_id" > "$scratch/status.json" 2>/dev/null || break
  state=$(jq -r '.state // ""' "$scratch/status.json")
  failure_code=$(jq -r '.failure.code // ""' "$scratch/status.json")
  case "$state" in
    RUN_STATE_SUCCEEDED | RUN_STATE_FAILED | RUN_STATE_CANCELLED | RUN_STATE_UNKNOWN_RECONCILING) break ;;
  esac
  sleep 0.25
done
[[ "$run_exit" == 0 && "$state" == RUN_STATE_SUCCEEDED ]]
jq -se 'map(select(.semantic_event.kind == "SEMANTIC_EVENT_KIND_ASSISTANT_TEXT_DELTA") | .semantic_event.text)
  | join("") | contains("AGENTD_LINUX_OK")' "$scratch/run.jsonl" >/dev/null
inference=passed

replay=failed
detail='Persisted event history or after_seq replay did not match'
timeout 15s "${agentd[@]}" watch "$run_id" --follow=false > "$scratch/replay.jsonl"
jq -se --arg run "$run_id" 'length >= 2 and (.[0].stream_id | length > 0)
  and (.[0].stream_id as $stream | all(to_entries[];
    .value.run_id == $run and .value.stream_id == $stream and (.value.seq | tonumber) == (.key + 1)))
  and .[-1].control_event.kind == "CONTROL_EVENT_KIND_RUN_TERMINAL"
  and .[-1].control_event.run_state == "RUN_STATE_SUCCEEDED"' "$scratch/replay.jsonl" >/dev/null
cursor=$(jq -sr '.[0].seq' "$scratch/replay.jsonl")
records=$(jq -s length "$scratch/replay.jsonl")
timeout 15s "${agentd[@]}" watch "$run_id" --follow=false --after-seq "$cursor" > "$scratch/resumed.jsonl"
jq -en --slurpfile full "$scratch/replay.jsonl" --slurpfile resumed "$scratch/resumed.jsonl" \
  '$full[1:] == $resumed' >/dev/null
replay=passed
detail='Model output, persisted terminal state, and cursor replay verified'
