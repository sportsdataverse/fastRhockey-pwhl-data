#!/bin/bash
# SECOND PUBLISHER (owner 2026-12-11, needs-me NM-0295): this droplet script and
# GitHub Actions .github/workflows/daily_pwhl_python.yml both publish to the same
# pwhl_* release tags. They stay safe together because each upload compares
# first (python/pwhl_data_build/publish.py skip_reason): an identical asset is
# skipped, and an asset the other publisher uploaded after this run started is
# left alone. On a conflicting git push the rebase keeps origin's copy for the
# same reason (sdv_commit_push, -X ours).
#
# Compile PWHL datasets with the Python compiler (python/pwhl_data_build).
#
# Drop-in replacement for daily_pwhl_R_processor.sh: same -s/-e contract, same
# per-season commit subject, same exit-code propagation, so sdv-orch's
# `data.build` stage can call either one.
#
#   bash scripts/daily_pwhl_python_processor.sh -s 2026 -e 2026
#
# Reads the raw finals from the sibling fastRhockey-pwhl-raw checkout (the
# `raw.scrape` stage runs first and self-commits there), writes parquet into
# pwhl/, and uploads parquet + rds + csv to the pwhl_* releases. rds/csv are
# gitignored -- the releases are their distribution channel.

set -uo pipefail


# Commit + push, surviving a remote that moved while the build was running.
#
# Pulling BEFORE staging can only abort: the build has just rewritten tracked
# parquet/csv/json, so `git pull` refuses with "Your local changes would be
# overwritten by merge". The old form then committed anyway, pushed into a
# non-fast-forward rejection, and swallowed it -- a GREEN job that published
# nothing (wehoop-wnba-data 32192069433/32192069566, hoopR-nba-data 32204419012).
#
# Stage and commit FIRST so the tree is clean, then reconcile. `rebase --merge`
# rather than `pull --rebase`: the default am backend base64-encodes every blob
# it replays, which crawls on these binary-asset repos.
sdv_commit_push() {
  local msg="$1"; shift
  # Rotate any tracked *.log over 50 MiB before staging: GitHub's pre-receive hook rejects a
  # push carrying a blob over 100 MiB, and every later push then carries it too (2026-09-30,
  # cfb_player_stats_logfile_2026.log at 105 MB). A no-op where the droplet helper is absent.
  [ -x "${SDV_ROTATE_LOGS:-/mnt/sdv_repos/bin/rotate_tracked_logs.sh}" ] && "${SDV_ROTATE_LOGS:-/mnt/sdv_repos/bin/rotate_tracked_logs.sh}" -- "$@"
  git add -- "$@" >/dev/null 2>&1 || true
  if git diff --cached --quiet; then
    echo "nothing to commit for: $msg"
    return 0
  fi
  git commit -m "$msg" >/dev/null || { echo "::warning ::commit failed: $msg"; return 1; }
  local attempt
  for attempt in 1 2 3; do
    if git push origin HEAD >/dev/null 2>&1; then
      echo "pushed: $msg (attempt $attempt)"
      return 0
    fi
    echo "push rejected (attempt $attempt); syncing with origin"
    git fetch --quiet origin main || true
    # -X ours = keep origin's side of a conflicting file: with two publishers, a
    # commit that landed after this run's pull is the newer build (see header).
    if ! git rebase --merge -X ours origin/main >/dev/null 2>&1; then
      git rebase --abort >/dev/null 2>&1 || true
      echo "::error ::cannot rebase onto origin/main for: $msg"
      return 1
    fi
  done
  echo "::error ::push still rejected after 3 attempts: $msg"
  return 1
}

while getopts s:e: flag; do
    case "${flag}" in
        s) START_YEAR=${OPTARG};;
        e) END_YEAR=${OPTARG};;
        *) echo "Usage: $0 -s <start_year> -e <end_year>"; exit 1;;
    esac
done

if [ -z "${START_YEAR:-}" ] || [ -z "${END_YEAR:-}" ]; then
    echo "Usage: $0 -s <start_year> -e <end_year>"
    exit 1
fi

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
REPOS_ROOT="${SDV_REPOS:-/mnt/sdv_repos}"
RAW_ROOT="${PWHL_RAW_ROOT:-${REPOS_ROOT}/fastRhockey-pwhl-raw}"
OUT_DIR="${REPO_DIR}/pwhl"

# Call the project venv's interpreter by absolute path rather than going through
# `uv run`. sdv-orch invokes this from a systemd unit, whose PATH is the systemd
# default (/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin) and does
# NOT include /root/.local/bin where uv lives -- so `uv` exits 127 there while
# working fine in an interactive shell. The venv is the repo-root one `uv sync`
# builds (pyproject.toml is at the root; python/.venv is a stale pre-move copy).
PYBIN="${PWHL_PYBIN:-${REPO_DIR}/.venv/bin/python}"
UV="${UV:-$(command -v uv || echo /root/.local/bin/uv)}"
# The numbered stages are top-level modules in python/, not installed: put them on
# the path, as scripts/pwhl_data.sh does. Without it every stage died with
# "No module named pwhl_data_01_pbp_creation" from 2026-09-01 on.
export PYTHONPATH="${REPO_DIR}/python${PYTHONPATH:+:${PYTHONPATH}}"

# Fail before touching git if the upstream checkout isn't where we expect. A
# missing raw root would otherwise compile zero games and "succeed", quietly
# publishing nothing.
if [ ! -d "${RAW_ROOT}/pwhl/json/final" ]; then
    echo "::error ::raw finals not found at ${RAW_ROOT}/pwhl/json/final"
    exit 1
fi

if [ ! -x "${PYBIN}" ]; then
    echo "::error ::python venv not found at ${PYBIN} -- run 'uv sync' in ${REPO_DIR}"
    exit 1
fi

cd "${REPO_DIR}" || exit 1
mkdir -p logs

ANY_FAILED=0
for i in $(seq "${START_YEAR}" "${END_YEAR}"); do
    LOGFILE="logs/fastRhockey_pwhl_data_logfile_${i}.log"
    TMPLOG=$(mktemp "/tmp/fastRhockey_pwhl_data_logfile_${i}.XXXXXX.log")
    echo "=== Processing PWHL data for season $i (Python) ==="
    RCFILE=$(mktemp "/tmp/_pwhl_rc_${i}.XXXXXX")

    # Tee inside the block writes to /tmp (untracked) so the `git pull` calls
    # don't trip over their own log output being written to a tracked file.
    {
        # A failed pull would build with stale compiler code: fail the season instead.
        if ! git pull >> /dev/null; then
            echo "::error ::git pull failed in ${REPO_DIR}; not building on a stale tree"
            echo "COMPILE_RC=1" > "${RCFILE}"
            exit 1  # leaves this subshell only; the season is reported failed below
        fi
        # The pull brings a new uv.lock, but nothing installed it: until 2026-12-30 this
        # venv ran a two-month-old sportsdataverse-py while GitHub Actions built the same
        # releases on the newest. Current already = a second or two. All extras and groups,
        # or the sync removes what the model and docs jobs in this venv use.
        if [ -z "${PWHL_PYBIN:-}" ] && ! "${UV}" sync --frozen --all-extras --all-groups --quiet; then
            echo "::error ::uv sync failed in ${REPO_DIR}; not building on an old sportsdataverse-py"
            echo "COMPILE_RC=1" > "${RCFILE}"
            exit 1  # leaves this subshell only; the season is reported failed below
        fi
        git config --local user.email "action@github.com"
        git config --local user.name "Github Action"
        # After the data pull (a pulled parquet is not this run's build) and before
        # the raw pull and the compile read raw: the publish guard treats a remote
        # asset uploaded after this moment as newer than ours, and skips local files
        # older than it.
        RUN_STARTED=$(date -u +%s)
        # Build from raw as new as origin's: GitHub Actions reads origin live, and the
        # publish guard assumes a later run read newer raw. A failed pull (diverged,
        # or the :40 git_pull sweep in the same repo) fails the season, not a stale build.
        if ! git -C "${RAW_ROOT}" pull --ff-only --quiet; then
            echo "::error ::cannot fast-forward ${RAW_ROOT}; not building from stale raw"
            echo "COMPILE_RC=1" > "${RCFILE}"
            exit 1  # leaves this subshell only; the season is reported failed below
        fi

        COMPILE_RC_I=0
        for f in python/pwhl_data_[0-9][0-9]_*_creation.py; do
            mod=$(basename "$f" .py)
            "${PYBIN}" -m "${mod}" \
                -s "$i" --raw-root "${RAW_ROOT}" --out "${OUT_DIR}" || COMPILE_RC_I=$?
        done
        # Publish and commit only a season whose every stage succeeded, as the Actions
        # publisher does: a stage that died mid-write can leave a truncated file or
        # one format of a dataset rebuilt and the others not. Uploading is idempotent
        # (unchanged assets are skipped, the rest --clobber).
        if [ "${COMPILE_RC_I}" = "0" ]; then
            "${PYBIN}" -m pwhl_data_19_publish -s "${i}" --out-dir "${OUT_DIR}" \
                --run-started "${RUN_STARTED}" || COMPILE_RC_I=$?
        else
            echo "::warning ::a stage failed for season $i; not publishing or committing it"
            # Drop the partial build from the tree: left modified, it would come back
            # through the stash pop below and make every later run's `git pull` refuse.
            git checkout -- pwhl && git clean -fdq -- pwhl
        fi
        echo "COMPILE_RC=${COMPILE_RC_I}" > "${RCFILE}"

        # this block runs in a subshell (it feeds tee): hand the push status out
        # through the rc file, as COMPILE_RC does -- a bare PUSH_RC=1 here was lost
        if [ "${COMPILE_RC_I}" = "0" ]; then
            sdv_commit_push "PWHL Data Updated (Start: $i End: $i)" pwhl \
                || echo "PUSH_RC=1" >> "${RCFILE}"
        fi
    } 2>&1 | tee "$TMPLOG"

    # no COMPILE_RC line = the block died early: a failure, never a default 0
    COMPILE_RC=$(sed -n 's/^COMPILE_RC=//p' "${RCFILE}")
    COMPILE_RC=${COMPILE_RC:-missing}
    grep -q '^PUSH_RC=1' "${RCFILE}" && PUSH_RC=1
    rm -f "${RCFILE}"

    cp "$TMPLOG" "$LOGFILE"
    git stash -u --quiet 2>/dev/null || true
    git pull --rebase >> /dev/null || true
    git stash pop --quiet 2>/dev/null || true
    sdv_commit_push "PWHL Data log update (Start: $i End: $i)" $LOGFILE || PUSH_RC=1
    rm -f "$TMPLOG"

    # Surface a failed compile rather than masking it with a successful push;
    # finish the remaining seasons first.
    if [ "${COMPILE_RC}" != "0" ]; then
        echo "::error ::pwhl_data compile or publish for season $i exited with code ${COMPILE_RC}"
        ANY_FAILED=1
    fi
done

if [ "${ANY_FAILED}" != "0" ]; then
    echo "::error ::At least one season's compile exited non-zero. See per-season logs."
    exit 1
fi

# A rejected push is a FAILED run, not a green one. Release assets upload on a
# separate path and can succeed while the repo mirror is left stale.
if [ "${PUSH_RC:-0}" != "0" ]; then
  echo "::error ::At least one commit failed to reach origin; the repo mirror is stale."
  exit 1
fi
