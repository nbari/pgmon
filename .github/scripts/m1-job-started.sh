#!/bin/sh
# Install a read-only copy outside the runner application and job workspace.
# Set ACTIONS_RUNNER_HOOK_JOB_STARTED to its absolute path in the VM environment.

if [ "${GITHUB_EVENT_NAME:-}" = push ]; then
    case "${GITHUB_REPOSITORY:-}" in
        nbari/pgmon|nbari/backup) exit 0 ;;
    esac
fi

printf '%s\n' 'M1 runner refused the job. Only pushes to nbari/pgmon or nbari/backup are allowed.' >&2
exit 1
