#!/usr/bin/env bash
set -euo pipefail

branch=${1:-}
if [[ $# -gt 1 ]]; then
  printf 'Usage: check-branch-name [branch]\n' >&2
  exit 2
fi
if [[ -z $branch ]]; then
  branch=$(git symbolic-ref --quiet --short HEAD) || {
    printf 'Cannot determine the branch name from a detached HEAD.\n' >&2
    exit 1
  }
fi

conventional='^(feat|fix|docs|style|refactor|perf|test|build|ci|chore|revert|release|hotfix|prototype)/[a-z0-9]+(-[a-z0-9]+)*$'
renovate='^renovate/[a-z0-9]([a-z0-9._/-]*[a-z0-9])?$'
if [[ $branch == main || $branch =~ $conventional || $branch =~ $renovate ]]; then
  exit 0
fi

printf '%s\n' \
  "Invalid branch name: $branch" \
  'Use <type>/<lowercase-kebab-description>, for example feat/mail-search.' \
  'Allowed types: feat, fix, docs, style, refactor, perf, test, build, ci,' \
  'chore, revert, release, hotfix, and prototype. The main and renovate/*' \
  'branches are also allowed.' >&2
exit 1
