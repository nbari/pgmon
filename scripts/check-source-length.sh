#!/usr/bin/env bash
# Enforce the source file length limit for Git-tracked and new source files.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
limit=500

git ls-files -z --cached --others --exclude-standard -- \
    '*.rs' '*.py' '*.sh' '*.just' '.justfile' 'scripts/dev-*' \
    '.github/workflows/*.yml' '.github/actions/*/action.yml' |
{
    status=0
    while IFS= read -r -d '' path; do
        [[ -f "$path" ]] || continue
        lines="$(awk 'END { print NR }' "$path")"
        if (( lines >= limit )); then
            printf '%s has %s lines. Source files must have fewer than %s lines.\n' \
                "$path" "$lines" "$limit" >&2
            status=1
        fi
    done
    exit "$status"
}
