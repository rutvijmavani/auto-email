#!/bin/bash
# deploy/configure-redis.sh — Enable Redis AOF persistence (one-time setup).
#
# Reduces the data-loss window from ~5 minutes (RDB snapshot) to ~1 second
# (AOF fsync every second).  This protects detail queue entries that haven't
# yet been flushed to a PostgreSQL `pending_detail` row.
#
# Safe to re-run — it checks before changing anything.
#
# Run ONCE on the server after initial setup:
#   sudo bash deploy/configure-redis.sh
#
# Requirements: Redis running, redis-cli available, sudo access.

set -euo pipefail

REDIS_CLI="${REDIS_CLI:-redis-cli}"

# Optional connection env vars — mirror the settings used by the Python stack.
# REDIS_SOCKET takes precedence over host/port when both are set.
REDIS_HOST="${REDIS_HOST:-}"
REDIS_PORT="${REDIS_PORT:-}"
REDIS_AUTH="${REDIS_AUTH:-}"
REDIS_SOCKET="${REDIS_SOCKET:-}"

declare -a _REDIS_ARGS=()
if [[ -n "$REDIS_SOCKET" ]]; then
    _REDIS_ARGS+=(-s "$REDIS_SOCKET")
else
    [[ -n "$REDIS_HOST" ]] && _REDIS_ARGS+=(-h "$REDIS_HOST")
    [[ -n "$REDIS_PORT" ]] && _REDIS_ARGS+=(-p "$REDIS_PORT")
fi
# REDIS_AUTH is kept out of _REDIS_ARGS — passing -a on the command line exposes
# the password in /proc/<pid>/cmdline and ps output.  redis-cli honours the
# REDISCLI_AUTH environment variable instead, which is scoped to each invocation.
_rcli() { REDISCLI_AUTH="${REDIS_AUTH}" "$REDIS_CLI" "${_REDIS_ARGS[@]+"${_REDIS_ARGS[@]}"}" "$@"; }

REDIS_CONF_CANDIDATES=(
    /etc/redis/redis.conf
    /etc/redis.conf
    /usr/local/etc/redis.conf
)

echo "════════════════════════════════════════════════════════════"
echo "  Mail Pipeline — Redis AOF persistence setup"
echo "════════════════════════════════════════════════════════════"

# ── Must be root ──────────────────────────────────────────────────────────────
if [[ $EUID -ne 0 ]]; then
    echo "[ERROR] Run with sudo: sudo bash deploy/configure-redis.sh"
    exit 1
fi

# ── Check Redis is reachable ──────────────────────────────────────────────────
if ! _rcli ping > /dev/null 2>&1; then
    echo "[ERROR] Cannot reach Redis (redis-cli ping failed)."
    echo "        Is Redis running?  sudo systemctl status redis"
    exit 1
fi

# ── Redis 7.2 or newer: Gmail recovery waits on WAITAOF before it moves a cursor ─
REDIS_VERSION="$(_rcli INFO server | tr -d '\r' | sed -n 's/^redis_version://p')"
if ! printf '%s\n7.2.0\n' "$REDIS_VERSION" | sort -V -C -r; then
    echo "[ERROR] Redis $REDIS_VERSION is older than 7.2: WAITAOF (used before the Gmail cursor moves) is missing."
    echo "        Upgrade Redis to 7.2 or newer."
    exit 1
fi

REDIS_VERSION=$(_rcli INFO server 2>/dev/null | grep redis_version | cut -d: -f2 | tr -d '[:space:]' || true)
echo ""
echo "► Redis version: $REDIS_VERSION"

# ── Apply CONFIG SET immediately (takes effect without restart) ───────────────
echo ""
echo "► Applying AOF config via CONFIG SET (live — no restart needed)..."

current_aof=$(_rcli CONFIG GET appendonly            | tail -1)
current_fsync=$(_rcli CONFIG GET appendfsync          | tail -1)
current_rwpct=$(_rcli CONFIG GET auto-aof-rewrite-percentage | tail -1)
current_rwmin=$(_rcli CONFIG GET auto-aof-rewrite-min-size   | tail -1)

echo "  Current appendonly                 : $current_aof"
echo "  Current appendfsync                : $current_fsync"
echo "  Current auto-aof-rewrite-percentage: $current_rwpct"
echo "  Current auto-aof-rewrite-min-size  : $current_rwmin"

# Check all four settings — a partial previous run may have set only
# appendonly+appendfsync but skipped the rewrite thresholds.
AOF_CHANGED=0
AOF_NEWLY_ENABLED=0   # set only when appendonly transitions no → yes

if [[ "$current_aof"   == "yes"     &&
      "$current_fsync" == "everysec" &&
      "$current_rwpct" == "100"      &&
      # Redis < 7 returns bytes ("67108864"); Redis 7+ returns "64mb".
      # Accept either form so the idempotence check works on all versions.
      ( "$current_rwmin" == "64mb" || "$current_rwmin" == "67108864" ) ]]; then
    echo "  ✓ AOF already fully configured — nothing to change."
else
    AOF_CHANGED=1
    [[ "$current_aof" != "yes" ]] && AOF_NEWLY_ENABLED=1

    _rcli CONFIG SET appendonly yes
    echo "  Set appendonly                     = yes"

    _rcli CONFIG SET appendfsync everysec
    echo "  Set appendfsync                    = everysec"

    # AOF rewrite (compaction): Redis rewrites the AOF to just the minimal
    # commands needed to recreate the current in-memory state, discarding
    # all historical intermediate writes.  Without this the file grows
    # indefinitely — e.g. 1,440 heartbeat writes/hour collapse to 4 lines.
    # Trigger: when file doubles vs its size after the last rewrite (100%)
    # and is at least 64 MB.  These are the Redis defaults but we set them
    # explicitly so the config is self-documenting and version-independent.
    _rcli CONFIG SET auto-aof-rewrite-percentage 100
    echo "  Set auto-aof-rewrite-percentage    = 100"

    _rcli CONFIG SET auto-aof-rewrite-min-size 64mb
    echo "  Set auto-aof-rewrite-min-size      = 64mb"
fi

# ── Persist to redis.conf so it survives a Redis restart ─────────────────────
echo ""
echo "► Persisting to redis.conf..."

REDIS_CONF=""
_conf_patched=0

# Prefer the config file actually loaded by the running redis-server process
# over the static candidate list — the two can differ on non-standard installs.
_redis_pid=$(pgrep -x redis-server 2>/dev/null | head -1 || true)
if [[ -n "$_redis_pid" ]] && [[ -f "/proc/$_redis_pid/cmdline" ]]; then
    _proc_conf=$(tr '\0' '\n' < "/proc/$_redis_pid/cmdline" | grep '\.conf' | head -1 || true)
    if [[ -n "$_proc_conf" ]] && [[ -f "$_proc_conf" ]]; then
        REDIS_CONF="$_proc_conf"
        echo "  Detected running config: $REDIS_CONF (from /proc/$_redis_pid/cmdline)"
    fi
fi

# Fall back to the static candidate list when process detection is unavailable.
if [[ -z "$REDIS_CONF" ]]; then
    for candidate in "${REDIS_CONF_CANDIDATES[@]}"; do
        if [[ -f "$candidate" ]]; then
            REDIS_CONF="$candidate"
            break
        fi
    done
fi

if [[ -z "$REDIS_CONF" ]]; then
    echo ""
    echo "  [ERROR] Could not find redis.conf in standard locations:"
    for c in "${REDIS_CONF_CANDIDATES[@]}"; do
        echo "         $c"
    done
    echo ""
    echo "  The CONFIG SET above is LIVE but will be lost on Redis restart."
    echo "  Redis AOF durability is NOT persistent until redis.conf is updated."
    echo "  Find your redis.conf and add these lines manually, then restart Redis:"
    echo ""
    echo "      appendonly      yes"
    echo "      appendfsync     everysec"
    echo "      auto-aof-rewrite-percentage 100"
    echo "      auto-aof-rewrite-min-size   64mb"
    echo ""
    echo "  Then: sudo systemctl restart redis"
    echo ""
    echo "  To skip this check (not recommended): re-run with SKIP_CONF_CHECK=1"
    if [[ "${SKIP_CONF_CHECK:-0}" != "1" ]]; then
        exit 1
    fi
else
    echo "  Found: $REDIS_CONF"
    # Back up before editing — compute timestamp once so cp and echo use the same path
    _bak="${REDIS_CONF}.bak.$(date +%Y%m%d_%H%M%S)"
    cp "$REDIS_CONF" "$_bak"
    echo "  Backup: $_bak"

    # Patch each directive — update in-place if present, append if missing
    _set_redis_conf() {
        local key="$1"
        local val="$2"
        local conf="$3"

        if grep -qE "^[[:space:]]*${key}[[:space:]]" "$conf"; then
            # Replace the active directive only — do NOT match commented examples
            # (the old pattern used [[:space:]#]* which turned "# appendonly no"
            # into a second active directive whenever the real one was present).
            sed -i "s|^[[:space:]]*${key}[[:space:]].*|${key} ${val}|" "$conf"
            echo "  Updated: $key $val"
        else
            # Append at end of file
            echo "" >> "$conf"
            echo "${key} ${val}" >> "$conf"
            echo "  Added:   $key $val"
        fi
    }

    _set_redis_conf appendonly      yes          "$REDIS_CONF"
    _set_redis_conf appendfsync     everysec     "$REDIS_CONF"
    _set_redis_conf auto-aof-rewrite-percentage 100    "$REDIS_CONF"
    _set_redis_conf auto-aof-rewrite-min-size   64mb   "$REDIS_CONF"

    echo ""
    echo "  Config saved. Reloading Redis config..."
    if ! _rcli CONFIG REWRITE > /dev/null 2>&1; then
        echo "  [WARN] CONFIG REWRITE failed — redis.conf may be read-only or Redis lacks write permission."
        echo "         The live CONFIG SET is active, but redis.conf was not updated by CONFIG REWRITE."
        if [[ -z "$_redis_pid" ]]; then
            echo "  [ERROR] Could not confirm the running Redis config path (no process detected)."
            echo "          Cannot guarantee AOF settings will survive a Redis restart."
            echo "          The file edits above may target the wrong redis.conf."
            echo "          Fix: ensure Redis is running and redis.conf is writable, then re-run."
            exit 1
        fi
        echo "         The file edits above already wrote the directives directly; this warning is non-fatal."
    fi
    _conf_patched=1
fi

# ── Trigger AOF rewrite only when appendonly was newly enabled ────────────────
# BGREWRITEAOF creates the initial .aof file after appendonly is turned on.
# Skipped when only threshold settings changed (appendfsync / rewrite limits)
# because the existing .aof file is already current in that case, and an
# unnecessary rewrite wastes CPU on a large dataset.
if [[ "$AOF_NEWLY_ENABLED" -eq 1 ]]; then
    echo ""
    echo "► Triggering initial AOF rewrite (BGREWRITEAOF)..."
    # CONFIG SET appendonly yes can start an automatic rewrite; check before
    # issuing a second BGREWRITEAOF to avoid the BUSY error.
    _aof_rw_active=$(_rcli INFO persistence 2>/dev/null \
        | grep -E "^aof_rewrite_in_progress:|^aof_rewrite_scheduled:" \
        | awk -F: '{s+=$2} END {print s+0}')
    if [[ "${_aof_rw_active:-0}" -gt 0 ]]; then
        echo "  AOF rewrite already in progress — skipping BGREWRITEAOF."
    else
        _rcli BGREWRITEAOF
        echo "  AOF rewrite started in background."
    fi
    sleep 2
else
    echo ""
    if [[ "$AOF_CHANGED" -eq 1 ]]; then
        echo "► Skipping BGREWRITEAOF — appendonly was already enabled; only threshold settings changed."
    else
        echo "► Skipping BGREWRITEAOF — AOF was already fully configured."
    fi
fi

# ── Verify ────────────────────────────────────────────────────────────────────
echo ""
echo "► Verification:"
aof_enabled=$(_rcli CONFIG GET appendonly                    | tail -1)
aof_fsync=$(_rcli CONFIG GET appendfsync                     | tail -1)
aof_rwpct=$(_rcli CONFIG GET auto-aof-rewrite-percentage     | tail -1)
aof_rwmin=$(_rcli CONFIG GET auto-aof-rewrite-min-size       | tail -1)
aof_file=$(_rcli CONFIG GET appendfilename 2>/dev/null | tail -1 || echo "(unknown)")

echo "  appendonly                    : $aof_enabled  (want: yes)"
echo "  appendfsync                   : $aof_fsync   (want: everysec)"
echo "  auto-aof-rewrite-percentage   : $aof_rwpct  (want: 100)"
echo "  auto-aof-rewrite-min-size     : $aof_rwmin  (want: 64mb)"
echo "  AOF file                      : $aof_file"

if [[ "$aof_enabled" == "yes"     &&
      "$aof_fsync"   == "everysec" &&
      "$aof_rwpct"   == "100"      &&
      ( "$aof_rwmin" == "64mb" || "$aof_rwmin" == "67108864" ) ]]; then
    echo ""
    if [[ "$_conf_patched" -eq 0 ]]; then
        echo "  ✓ AOF settings are LIVE (active in Redis process)"
        echo "  [WARN] redis.conf was NOT updated (SKIP_CONF_CHECK=1) — settings will revert on Redis restart"
    else
        echo "  ✓ AOF persistence is ACTIVE"
        echo "  ✓ redis.conf updated — settings survive Redis restart"
    fi
    echo "  ✓ Data-loss window: ~1 second (AOF fsync everysec)"
    echo "  ✓ AOF compaction:   auto-rewrite when file doubles (≥64 MB)"
else
    echo ""
    echo "  [ERROR] AOF settings did not apply correctly — check Redis logs."
    exit 1
fi

echo ""
echo "════════════════════════════════════════════════════════════"
echo "  Redis AOF setup complete!"
echo ""
echo "  What changed:"
echo "    Before: RDB snapshots every ~5 min → up to 5 min of data loss"
echo "            on crash (detail queue entries may be lost)"
echo "    After:  AOF fsync every 1 second → max 1 second of data loss"
echo ""
echo "  AOF file size is controlled by automatic rewriting (compaction):"
echo "    Redis rewrites the AOF when it doubles vs its last-rewrite size"
echo "    AND is ≥64 MB.  Rewriting collapses history into just the minimal"
echo "    commands to recreate current state — e.g. 1,440 heartbeat writes"
echo "    per hour collapse to 4 lines.  File never exceeds ~2× live data."
echo "    Trigger manually any time: redis-cli BGREWRITEAOF"
echo ""
echo "  The detail queue also has a PostgreSQL fallback:"
echo "    pending_detail rows survive any Redis crash and are rebuilt"
echo "    automatically by the scheduler (pipeline.py --rebuild)."
echo ""
echo "  Useful commands:"
echo "    redis-cli INFO persistence     # AOF status + last save time"
echo "    redis-cli DEBUG SLEEP 0        # test Redis is responsive"
echo "════════════════════════════════════════════════════════════"
