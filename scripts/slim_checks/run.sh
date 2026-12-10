#!/usr/bin/env bash
# Slim install checks (docs/slim-builds-ci.md). Each check runs in its own fresh venv under
# $SLIM_VENVS (default /tmp/slim-venvs), from the repository root:
#
#   scripts/slim_checks/run.sh core                 core only: no driver installed, entry points
#                                                   import, the agent serves without drivers
#   scripts/slim_checks/run.sh extras <name>...     core + one extra at a time: the integration's
#                                                   driver and client modules import, its unit
#                                                   tests pass
#   scripts/slim_checks/run.sh extras --shard i/n   this node's share of every manifest integration
#
# Every failure prints one `slim-check <scope>: ...` line; they are repeated at the end. Exits 1
# when any check failed. Needs python3 >= 3.11 (tomllib) and network access to the package index.
set -uo pipefail

ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$ROOT" || exit 2
CHECK=scripts/slim_checks/slim_check.py
VENVS="${SLIM_VENVS:-/tmp/slim-venvs}"
PYTHON="${PYTHON:-python3}"
FAILURES=()
# The installed package's version does not matter here; this avoids needing git metadata.
export SETUPTOOLS_SCM_PRETEND_VERSION_FOR_MCD_AGENT="${SETUPTOOLS_SCM_PRETEND_VERSION_FOR_MCD_AGENT:-0.0.0}"

# Test tools, at the versions requirements-dev.txt pins (no driver among them).
test_tools() {
  grep -E '^(pytest|responses|python-box)==' requirements-dev.txt
}

# The agent's wheel, built once: every venv installs it with a different extra.
WHEEL=""
build_wheel() {
  [ -n "$WHEEL" ] && return 0
  rm -rf "$VENVS/wheel" && mkdir -p "$VENVS/wheel" || return 1
  "$PYTHON" -m pip wheel --quiet --no-deps --wheel-dir "$VENVS/wheel" . 2>"$VENVS/wheel.log" || {
    cat "$VENVS/wheel.log"
    return 1
  }
  WHEEL=$(ls "$VENVS"/wheel/*.whl) && echo "built $(basename "$WHEEL")"
}

# Every image upgrades pip and setuptools in its environment (Dockerfile), and a driver may rely on
# setuptools' distutils shim on Python >= 3.12 (lambda-git does), so the venvs get it too.
new_venv() {
  rm -rf "$VENVS/$1"
  "$PYTHON" -m venv "$VENVS/$1" && "$VENVS/$1/bin/pip" install --quiet --upgrade setuptools
}

record() {
  FAILURES+=("$1")
  echo "$1"
}

# Run slim_check.py; its failure lines (`slim-check ...:` other than `: ok`) go to the summary.
check() {
  local out line status
  out=$("$@" 2>&1)
  status=$?
  echo "$out"
  while IFS= read -r line; do
    case "$line" in
      "slim-check "*": ok"*) ;;
      "slim-check "*) FAILURES+=("$line") ;;
    esac
  done <<< "$out"
  if [ $status -ne 0 ] && ! grep -q '^slim-check ' <<< "$out"; then
    record "slim-check: $* exited $status (see above)"
  fi
}

run_core() {
  local started=$SECONDS py="$VENVS/core/bin/python"
  # Core is install_requires (requirements/core.in) at the lock's versions; the platform add-ons
  # (Azure Functions, Cloud Run logging, apig-wsgi) are installed by those images on top of it.
  if ! build_wheel || ! new_venv core || ! "$VENVS/core/bin/pip" install --quiet "$WHEEL" -c requirements.txt \
      -r requirements-azure.txt -r requirements-cloudrun.txt -r requirements-lambda.txt \
      $(test_tools); then
    record "slim-check core: pip could not install core (mcd-agent without extras)"
    return
  fi
  echo "core installed in $((SECONDS - started))s"
  check "$py" "$CHECK" core
  # The agent answers health, connector types and a refused execute with every driver blocked,
  # and the helper's own tests.
  if ! "$py" -m pytest -p no:cacheprovider --noconftest -q tests/test_core_starts_alone.py \
      tests/test_slim_check.py; then
    record "slim-check core: tests/test_core_starts_alone.py or tests/test_slim_check.py failed (see above)"
  fi
  echo "core checks took $((SECONDS - started))s"
}

run_extra() {
  local name="$1" started=$SECONDS py="$VENVS/$1/bin/python" tests
  echo "=== $name"
  if ! build_wheel || ! new_venv "$name" || ! "$VENVS/$name/bin/pip" install --quiet "$WHEEL[$name]" \
      -c requirements.txt $(test_tools); then
    record "slim-check $name: pip could not install mcd-agent[$name] with the lock as constraints"
    return
  fi
  check "$py" "$CHECK" extra "$name"
  if ! tests=$("$py" "$CHECK" tests "$name"); then
    record "slim-check $name: could not list its unit tests (slim_check.py tests $name failed, see above)"
  elif [ -n "$tests" ]; then
    # shellcheck disable=SC2086
    if ! "$py" -m pytest -p no:cacheprovider -q $tests; then
      record "slim-check $name: unit tests fail with only mcd-agent[$name] installed: $(echo $tests)"
    fi
  else
    echo "slim-check $name: no unit test file references only this integration"
  fi
  rm -rf "${VENVS:?}/$name"
  echo "=== $name took $((SECONDS - started))s"
}

case "${1:-}" in
  core)
    run_core
    ;;
  extras)
    shift
    if [ "${1:-}" = "--shard" ]; then
      names=$("$PYTHON" "$CHECK" names --shard "${2:-}") || exit 2
    elif [ $# -gt 0 ]; then
      names="$*"
    else
      names=$("$PYTHON" "$CHECK" names) || exit 2
    fi
    echo "integrations: $(echo $names)"
    for name in $names; do run_extra "$name"; done
    ;;
  *)
    echo "usage: $0 core | extras [<name>... | --shard <index>/<total>]" >&2
    exit 2
    ;;
esac

if [ ${#FAILURES[@]} -gt 0 ]; then
  echo
  echo "${#FAILURES[@]} slim check(s) failed:"
  printf '  %s\n' "${FAILURES[@]}"
  exit 1
fi
echo "slim checks passed"
