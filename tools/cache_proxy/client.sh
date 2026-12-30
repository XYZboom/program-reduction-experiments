#!/usr/bin/env bash
# External cache wrapper client.  Never modifies the dataset entry or reducer.
# On a miss it runs the original entry predict.sh and reports its wall time.
set -uo pipefail

now_ns() {
  local t=${EPOCHREALTIME:-}
  if [ -z "$t" ]; then
    NOW_NS=$(date +%s%N)
    return
  fi
  local s=${t%.*}
  local f=${t#*.}
  NOW_NS=$(( 10#$s * 1000000000 + 10#$f * 1000 ))
}

die_or_fallback() {
  local reason="$1"
  local predict="$2"
  local candidate="$3"
  if [ -n "${CACHE_CLIENT_ERROR_LOG:-}" ]; then
    printf '%s\t%s\t%s\n' "$(date +%s%N)" "$reason" "$candidate" >> "$CACHE_CLIENT_ERROR_LOG"
  fi
  if [ "${CACHE_FAIL_POLICY:-closed}" = "oracle" ]; then
    "$predict" "$candidate" >/dev/null 2>&1
    return $?
  fi
  return 125
}

now_ns
START_NS=$NOW_NS
candidate="${1:?candidate path required}"
predict="${CACHE_REAL_PREDICT:-}"
entry="${CACHE_ENTRY:-}"
if [ -z "$entry" ] && [ -n "$predict" ]; then
  entry=$(dirname "$predict")
fi
if [ -z "$entry" ]; then
  echo "cache client: CACHE_ENTRY or CACHE_REAL_PREDICT is required" >&2
  exit 125
fi
if [ -z "$predict" ]; then
  predict="$entry/predict.sh"
fi
if [ ! -x "$predict" ]; then
  echo "cache client: original predict.sh not executable: $predict" >&2
  exit 125
fi
host="${CACHE_HOST:-127.0.0.1}"
port="${CACHE_PORT:?CACHE_PORT not set}"
timeout_s="${CACHE_TIMEOUT:-5}"
code=125
resp=""

if ! exec 3<>"/dev/tcp/$host/$port"; then
  die_or_fallback "cache_connect_failed" "$predict" "$candidate"
  code=$?
else
  if ! printf 'L\t%s\t%s\n' "$entry" "$candidate" >&3; then
    exec 3<&- 3>&-
    die_or_fallback "cache_send_failed" "$predict" "$candidate"
    code=$?
  elif ! IFS= read -r -t "$timeout_s" resp <&3; then
    exec 3<&- 3>&-
    die_or_fallback "cache_read_timeout" "$predict" "$candidate"
    code=$?
  else
    exec 3<&- 3>&-
    case "${resp%%$'\t'*}" in
      H)
        rest=${resp#*$'\t'}
        code=${rest%%$'\t'*}
        ;;
      M)
        rest=${resp#*$'\t'}
        IFS=$'\t' read -r key cand_sha kind <<< "$rest"
        now_ns
        t0=$NOW_NS
        "$predict" "$candidate" >/dev/null 2>&1
        code=$?
        now_ns
        miss_ns=$(( NOW_NS - t0 ))
        if [ -n "${key:-}" ]; then
          if exec 3<>"/dev/tcp/$host/$port"; then
            if printf 'S\t%s\t%s\t%s\t%s\t%s\t%s\n' "$entry" "$key" "$cand_sha" "$kind" "$miss_ns" "$code" >&3; then
              if ! IFS= read -r -t "$timeout_s" _store_resp <&3; then
                [ -n "${CACHE_CLIENT_ERROR_LOG:-}" ] && printf '%s\t%s\t%s\n' "$(date +%s%N)" "cache_store_timeout" "$candidate" >> "$CACHE_CLIENT_ERROR_LOG"
              elif [ "$_store_resp" != "OK" ]; then
                [ -n "${CACHE_CLIENT_ERROR_LOG:-}" ] && printf '%s\t%s\t%s\n' "$(date +%s%N)" "cache_store_rejected" "$candidate" >> "$CACHE_CLIENT_ERROR_LOG"
              fi
            fi
            exec 3<&- 3>&-
          else
            [ -n "${CACHE_CLIENT_ERROR_LOG:-}" ] && printf '%s\t%s\t%s\n' "$(date +%s%N)" "cache_store_connect_failed" "$candidate" >> "$CACHE_CLIENT_ERROR_LOG"
          fi
        fi
        ;;
      *)
        die_or_fallback "cache_bad_response" "$predict" "$candidate"
        code=$?
        ;;
    esac
  fi
fi

now_ns
END_NS=$NOW_NS
if [ -n "${CACHE_CALL_LOG:-}" ]; then
  printf '%s\t%s\t%s\n' "$START_NS" "$END_NS" "$code" >> "$CACHE_CALL_LOG"
fi
exit "$code"
