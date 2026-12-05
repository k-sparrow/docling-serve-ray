#!/usr/bin/env bash
# -------------------------------------
# Copyright (c) 2026, Dror Kabely
# -------------------------------------
#
# Which projects' Docker jobs a change needs, as GitHub Actions step outputs:
#
#   tools/ci/changed_projects.sh <base-sha> [<head>]  >> "$GITHUB_OUTPUT"
#   git diff --name-only ... | tools/ci/changed_projects.sh -   # paths on stdin
#   infra=true
#   parsing=false
#   ...
#
# A project's job runs when the project itself changes, when anything it is
# brought up with changes (orchestration's suite brings up infra and parsing),
# or when a root file every build reads changes. No base (a push to main, the
# nightly run): every job runs.

set -euo pipefail

base=${1:-}
head=${2:-HEAD}

# Files every project's build and tests read.
root='^(MODULE\.bazel|MODULE\.bazel\.lock|requirements\.in|requirements_lock\.txt|go\.mod|go\.sum|BUILD\.bazel|\.bazelrc|\.bazelversion|\.bazelignore|pytest\.ini|tools/|\.github/)'

# Each project's job, and the directories its tests depend on.
declare -A deps=(
  [infra]='^infra/'
  [parsing]='^(infra|parsing)/'
  [orchestration]='^(infra|parsing|orchestration)/'
  [ingestion]='^ingestion/'
)

if [[ -z $base ]]; then
  changed=ALL
elif [[ $base == - ]]; then
  changed=$(cat)
else
  # base...head: what this branch changed since it left base, whatever
  # base has gained since.
  changed=$(git diff --name-only "$base...$head")
fi

# Markdown changes no test's outcome (READMEs live inside the projects).
if [[ $changed != ALL ]]; then
  changed=$(grep -vE '\.md$' <<<"$changed" || true)
fi

for project in infra parsing orchestration ingestion; do
  if [[ $changed == ALL ]] || grep -qE "$root|${deps[$project]}" <<<"$changed"; then
    echo "$project=true"
  else
    echo "$project=false"
  fi
done
