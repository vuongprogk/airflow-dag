"""
Git Sync DAG
============
Syncs one or more Git repositories on a configurable schedule.
Supports SSH keys and HTTPS (via Airflow Connections or env vars).
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Variable
from airflow.operators.bash import BashOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.utils.trigger_rule import TriggerRule

# ---------------------------------------------------------------------------
# Config — override via Airflow Variables or environment variables
# ---------------------------------------------------------------------------
REPO_URL    = Variable.get("GIT_SYNC_REPO_URL",    default_var=os.getenv("GIT_SYNC_REPO_URL",    "https://github.com/your-org/your-repo.git"))
REPO_BRANCH = Variable.get("GIT_SYNC_BRANCH",      default_var=os.getenv("GIT_SYNC_BRANCH",      "main"))
REPO_DIR    = Variable.get("GIT_SYNC_LOCAL_DIR",   default_var=os.getenv("GIT_SYNC_LOCAL_DIR",   "/opt/airflow/dags/synced_repo"))
SSH_KEY     = Variable.get("GIT_SYNC_SSH_KEY_PATH", default_var=os.getenv("GIT_SYNC_SSH_KEY_PATH", ""))

# ---------------------------------------------------------------------------
# Default args
# ---------------------------------------------------------------------------
default_args = {
    "owner":             "airflow",
    "depends_on_past":   False,
    "email_on_failure":  False,
    "email_on_retry":    False,
    "retries":           2,
    "retry_delay":       timedelta(minutes=3),
    "execution_timeout": timedelta(minutes=10),
}

# ---------------------------------------------------------------------------
# Helper: decide clone vs pull
# ---------------------------------------------------------------------------
def _branch_clone_or_pull(**context):
    import os
    repo_dir = context["params"]["repo_dir"]
    if os.path.isdir(os.path.join(repo_dir, ".git")):
        return "git_fetch"
    return "git_clone"


# ---------------------------------------------------------------------------
# DAG definition
# ---------------------------------------------------------------------------
with DAG(
    dag_id="git_sync",
    default_args=default_args,
    description="Sync a remote Git repository to a local directory",
    schedule_interval="*/15 * * * *",   # every 15 minutes — adjust as needed
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["git", "sync", "infra"],
    params={
        "repo_url":    REPO_URL,
        "repo_branch": REPO_BRANCH,
        "repo_dir":    REPO_DIR,
        "ssh_key":     SSH_KEY,
    },
    doc_md=__doc__,
) as dag:

    # ------------------------------------------------------------------
    # 1. Decide: clone (first run) or fetch (subsequent runs)
    # ------------------------------------------------------------------
    branch = BranchPythonOperator(
        task_id="branch_clone_or_pull",
        python_callable=_branch_clone_or_pull,
    )

    # ------------------------------------------------------------------
    # 2a. Clone (repo does not yet exist locally)
    # ------------------------------------------------------------------
    _ssh_prefix = (
        'GIT_SSH_COMMAND="ssh -i {{ params.ssh_key }} -o StrictHostKeyChecking=no" '
        if SSH_KEY else ""
    )

    git_clone = BashOperator(
        task_id="git_clone",
        bash_command=f"""
            set -euo pipefail
            echo "[git_sync] Cloning {{ params.repo_url }} → {{ params.repo_dir }}"
            {_ssh_prefix}git clone \\
                --branch {{ params.repo_branch }} \\
                --single-branch \\
                {{ params.repo_url }} \\
                {{ params.repo_dir }}
            echo "[git_sync] Clone complete."
        """,
    )

    # ------------------------------------------------------------------
    # 2b. Fetch + reset (repo already exists)
    # ------------------------------------------------------------------
    git_fetch = BashOperator(
        task_id="git_fetch",
        bash_command=f"""
            set -euo pipefail
            cd {{ params.repo_dir }}
            echo "[git_sync] Fetching origin..."
            {_ssh_prefix}git fetch --prune origin
            echo "[git_sync] Resetting to origin/{{ params.repo_branch }}"
            git checkout {{ params.repo_branch }}
            git reset --hard origin/{{ params.repo_branch }}
            echo "[git_sync] Fetch+reset complete."
        """,
    )

    # ------------------------------------------------------------------
    # 3. Post-sync: log status (runs after either clone or fetch)
    # ------------------------------------------------------------------
    log_status = BashOperator(
        task_id="log_sync_status",
        trigger_rule=TriggerRule.ONE_SUCCESS,
        bash_command="""
            set -euo pipefail
            cd {{ params.repo_dir }}
            echo "============================================"
            echo " Git Sync Status"
            echo "============================================"
            echo "  Repo    : {{ params.repo_url }}"
            echo "  Branch  : $(git rev-parse --abbrev-ref HEAD)"
            echo "  Commit  : $(git rev-parse HEAD)"
            echo "  Short   : $(git rev-parse --short HEAD)"
            echo "  Message : $(git log -1 --pretty=%s)"
            echo "  Author  : $(git log -1 --pretty='%an <%ae>')"
            echo "  Date    : $(git log -1 --pretty=%ci)"
            echo "  Synced  : $(date -u '+%Y-%m-%d %H:%M:%S UTC')"
            echo "============================================"
        """,
    )

    # ------------------------------------------------------------------
    # 4. Optional: run a post-sync hook script if it exists in the repo
    # ------------------------------------------------------------------
    post_sync_hook = BashOperator(
        task_id="post_sync_hook",
        bash_command="""
            HOOK="{{ params.repo_dir }}/.airflow/post_sync.sh"
            if [ -f "$HOOK" ]; then
                echo "[git_sync] Running post-sync hook: $HOOK"
                bash "$HOOK"
            else
                echo "[git_sync] No post-sync hook found at $HOOK — skipping."
            fi
        """,
    )

    # ------------------------------------------------------------------
    # Pipeline
    # ------------------------------------------------------------------
    branch >> [git_clone, git_fetch] >> log_status >> post_sync_hook
