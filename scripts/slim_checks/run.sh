#!/usr/bin/env bash
# Slim install checks (docs/slim-builds-ci.md). Each check runs in its own fresh venv under
# $SLIM_VENVS (default /tmp/slim-venvs), from the repository root:
#
#   scripts/slim_checks/run.sh core                 core only: no driver installed, the installed
#                                                   package and the entry points import, the agent
#                                                   serves without drivers; then core for each
#                                                   cloud (run_clouds)
#   scripts/slim_checks/run.sh extras <name>...     core + one extra at a time: the integration's
#                                                   driver and client modules import from the
#                                                   installed package, its unit tests pass
#   scripts/slim_checks/run.sh extras [--only a,b] --shard i/n
#                                                   this node's share of the manifest's
#                                                   integrations (or of the --only subset)
#
# Every failure prints one `slim-check <scope>: ...` line; they are repeated at the end. Exits 1
# when any check failed or there was nothing to check. Needs python3 >= 3.11 (tomllib) and
# network access to the package index. Sourcing the file defines the functions without running.
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
CHECK="$ROOT/scripts/slim_checks/slim_check.py"
VENVS="${SLIM_VENVS:-/tmp/slim-venvs}"
PYTHON="${PYTHON:-python3}"
FAILURES=()
# The installed package's version does not matter here; this avoids needing git metadata.
export SETUPTOOLS_SCM_PRETEND_VERSION_FOR_MCD_AGENT="${SETUPTOOLS_SCM_PRETEND_VERSION_FOR_MCD_AGENT:-0.0.0}"

# Test tools, at the versions requirements-dev.txt pins (no driver among them).
test_tools() {
  grep -E '^(pytest|responses|python-box)==' "$ROOT/requirements-dev.txt"
}

# The agent's wheel, built once: every venv installs it with a different extra. Built from a
# copy of the checkout without build/ and *.egg-info: setuptools reuses a stale build/lib, which
# would hide a package that lost its __init__.py. With git, the copy is the tracked and the
# untracked-but-not-ignored files; without it (a copied tree), everything but those two.
WHEEL=""
copy_source() {
  local dest="$1" f
  rm -rf "$dest" && mkdir -p "$dest" || return 1
  if git -C "$ROOT" rev-parse --is-inside-work-tree >/dev/null 2>&1; then
    (cd "$ROOT" && git ls-files -z -co --exclude-standard | while IFS= read -r -d '' f; do
      case "$ROOT/$f" in "$VENVS"/*) continue ;; esac  # SLIM_VENVS inside the checkout
      if [ -e "$f" ]; then printf '%s\0' "$f"; fi  # a deleted tracked file is not copied
    done | tar --null -cf - -T -) | tar -xf - -C "$dest"
  else
    cp -R "$ROOT/." "$dest" && rm -rf "$dest/build" "$dest"/*.egg-info
  fi
}

build_wheel() {
  [ -n "$WHEEL" ] && return 0
  rm -rf "$VENVS/wheel" && mkdir -p "$VENVS/wheel" || return 1
  copy_source "$VENVS/src" || { echo "could not copy $ROOT to $VENVS/src"; return 1; }
  (cd "$VENVS/src" && "$PYTHON" -m pip wheel --quiet --no-deps --wheel-dir "$VENVS/wheel" .) \
    2>"$VENVS/wheel.log" || {
    cat "$VENVS/wheel.log"
    return 1
  }
  WHEEL=$(ls "$VENVS"/wheel/*.whl) && echo "built $(basename "$WHEEL")"
}

# A bare venv: on Python >= 3.12 it has no setuptools, so an extra that needs it (looker-git:
# lambda-git imports distutils) must install it itself, as `pip install mcd-agent[<name>]` does.
new_venv() {
  rm -rf "$VENVS/$1"
  "$PYTHON" -m venv "$VENVS/$1"
}

record() {
  FAILURES+=("$1")
  echo "$1"
}

# Run a slim_check.py command. Its failure lines (any `slim-check <scope>: ...` line but the
# `slim-check <scope>: ok (...)` summary) go to the summary; a non-zero exit with no failure
# line is recorded as such.
check() {
  local out line status found=0
  out=$("$@" 2>&1)
  status=$?
  echo "$out"
  while IFS= read -r line; do
    if [[ "$line" =~ ^slim-check\ [a-z0-9-]+:\ ok\ \( ]]; then
      continue
    elif [[ "$line" == "slim-check "* ]]; then
      FAILURES+=("$line")
      found=1
    fi
  done <<< "$out"
  if [ $status -ne 0 ] && [ $found -eq 0 ]; then
    record "slim-check: $(basename "$2") ${*:3} exited $status (see above)"
  fi
}

run_core() {
  local started=$SECONDS py="$VENVS/core/bin/python"
  # Core is install_requires (requirements/core.in) at the lock's versions; the platform add-ons
  # (Azure Functions, Cloud Run logging, apig-wsgi) are installed by those images on top of it.
  if ! build_wheel || ! new_venv core || ! "$VENVS/core/bin/pip" install --quiet "$WHEEL" \
      -c "$ROOT/requirements.txt" -r "$ROOT/requirements-azure.txt" \
      -r "$ROOT/requirements-cloudrun.txt" -r "$ROOT/requirements-lambda.txt" $(test_tools); then
    record "slim-check core: pip could not install core (mcd-agent without extras)"
    return
  fi
  echo "core installed in $((SECONDS - started))s"
  check "$py" "$CHECK" core
  # The agent answers health, connector types and a refused execute with every driver blocked,
  # and the helper's own tests.
  if ! (cd "$ROOT" && "$py" -m pytest -p no:cacheprovider --noconftest -q \
      tests/test_core_starts_alone.py tests/test_slim_check.py); then
    record "slim-check core: tests/test_core_starts_alone.py or tests/test_slim_check.py failed (see above)"
  fi
  echo "core checks took $((SECONDS - started))s"
  run_clouds
}

# Core for each cloud of the manifest, in a venv of its own without the platform add-ons:
# mcd-agent[cloud-<name>] (plain mcd-agent for a cloud that runs on core, aws). Its SDK and the
# agent's credential and storage modules for it import, and no other cloud's SDK is installed.
run_clouds() {
  local cloud clouds install py
  if ! clouds=$("$PYTHON" "$CHECK" clouds) || [ -z "$clouds" ]; then
    record "slim-check: could not list the manifest's clouds"
    return
  fi
  for cloud in $clouds; do
    py="$VENVS/cloud-$cloud/bin/python"
    install="$WHEEL"
    if [ -f "$ROOT/requirements/cloud-$cloud.in" ]; then install="$WHEEL[cloud-$cloud]"; fi
    if ! build_wheel || ! new_venv "cloud-$cloud" || ! "$VENVS/cloud-$cloud/bin/pip" install \
        --quiet "$install" -c "$ROOT/requirements.txt"; then
      record "slim-check cloud-$cloud: pip could not install $(basename "$install") with the lock as constraints"
      continue
    fi
    # From outside the checkout, so the agent's modules come from the installed wheel.
    if ! cd "$VENVS"; then
      record "slim-check cloud-$cloud: cannot change to $VENVS to run the check outside the checkout"
      continue
    fi
    check "$py" "$CHECK" cloud "$cloud"
    cd "$ROOT" || return
    rm -rf "${VENVS:?}/cloud-$cloud"
  done
}

run_extra() {
  local name="$1" started=$SECONDS py="$VENVS/$1/bin/python" tests
  echo "=== $name"
  if ! build_wheel || ! new_venv "$name" || ! "$VENVS/$name/bin/pip" install --quiet \
      "$WHEEL[$name]" -c "$ROOT/requirements.txt" $(test_tools); then
    record "slim-check $name: pip could not install mcd-agent[$name] with the lock as constraints"
    return
  fi
  # From outside the checkout, so the agent's modules come from the installed wheel. Not in a
  # subshell: check() records the failures in this shell's FAILURES.
  if ! cd "$VENVS"; then
    record "slim-check $name: cannot change to $VENVS to run the check outside the checkout"
    return
  fi
  check "$py" "$CHECK" extra "$name"
  cd "$ROOT" || return
  if ! tests=$("$py" "$CHECK" tests "$name" 2>"$VENVS/tests.err"); then
    if [[ "$tests" == *"slim-check $name: "* ]]; then
      record "$(grep -m1 "^slim-check $name: " <<< "$tests")"
    else
      echo "$tests"
      cat "$VENVS/tests.err"
      record "slim-check $name: could not list its unit tests (see above)"
    fi
  elif [ -n "$tests" ]; then
    # shellcheck disable=SC2086
    if ! (cd "$ROOT" && "$py" -m pytest -p no:cacheprovider -q $tests); then
      record "slim-check $name: unit tests fail with only mcd-agent[$name] installed: $(echo $tests)"
    fi
  else
    echo "slim-check $name: no unit tests (NO_UNIT_TESTS in scripts/slim_checks/slim_check.py)"
  fi
  rm -rf "${VENVS:?}/$name"
  echo "=== $name took $((SECONDS - started))s"
}

# The names an `extras` run checks, one per line; exits non-zero when there are none.
extra_names() {
  local only="" spec=""
  while [ $# -gt 0 ]; do
    case "$1" in
      --only) only="${2:-}"; shift 2 ;;
      --shard) spec="${2:-}"; shift 2 ;;
      *) break ;;
    esac
  done
  if [ $# -gt 0 ]; then
    printf '%s\n' "$@"
  elif [ -n "$spec" ]; then
    "$PYTHON" "$CHECK" names --only "$only" --shard "$spec"
  else
    "$PYTHON" "$CHECK" names --only "$only"
  fi
}

summary() {
  if [ ${#FAILURES[@]} -gt 0 ]; then
    echo
    echo "${#FAILURES[@]} slim check(s) failed:"
    printf '  %s\n' "${FAILURES[@]}"
    return 1
  fi
  echo "slim checks passed"
}

main() {
  case "${1:-}" in
    core)
      run_core
      ;;
    extras)
      shift
      local names name
      if ! names=$(extra_names "$@") || [ -z "$names" ]; then
        record "slim-check: no integration to check (extras $*)"
      else
        echo "integrations: $(echo $names)"
        for name in $names; do run_extra "$name"; done
      fi
      ;;
    *)
      echo "usage: $0 core | extras [<name>... | [--only <a,b>] --shard <index>/<total>]" >&2
      return 2
      ;;
  esac
  summary
}

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
  main "$@"
fi
