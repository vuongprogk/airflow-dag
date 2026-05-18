# airflow-git-sync

An Airflow project that syncs a remote Git repository to a local directory on a configurable schedule.

## Features

- Clones the repo on first run, then fetches + resets on subsequent runs
- Supports HTTPS and SSH (private key) authentication
- Configurable via Airflow Variables or environment variables
- Runs a `.airflow/post_sync.sh` hook in the repo if present
- One active run at a time (`max_active_runs=1`)
- Dockerized with Postgres backend

---

## Quick Start

### 1. Clone this repo

```bash
git clone https://github.com/your-org/airflow-git-sync.git
cd airflow-git-sync
```

### 2. Configure environment

```bash
cp .env.example .env
# Edit .env with your Git repo URL, branch, and credentials
```

### 3. Start Airflow

```bash
docker compose up airflow-init   # first time only
docker compose up -d
```

Airflow UI: http://localhost:8080 (default: airflow / airflow)

### 4. Trigger the DAG

In the UI, enable and trigger `git_sync`, or wait for the 15-minute schedule.

---

## Configuration

| Variable | Default | Description |
|---|---|---|
| `GIT_SYNC_REPO_URL` | `https://github.com/your-org/your-repo.git` | Remote repo URL |
| `GIT_SYNC_BRANCH` | `main` | Branch to track |
| `GIT_SYNC_LOCAL_DIR` | `/opt/airflow/dags/synced_repo` | Local clone path |
| `GIT_SYNC_SSH_KEY_PATH` | _(empty)_ | Path to SSH private key |

Set via `.env`, environment variables, or Airflow Variables (Admin → Variables).

---

## Private Repos (SSH)

1. Generate or use an existing SSH key pair
2. Add the **public key** as a deploy key in your GitHub/GitLab repo
3. In `.env`:

```env
SSH_KEY_PATH=/home/youruser/.ssh/id_rsa
GIT_SYNC_SSH_KEY_PATH=/home/airflow/.ssh/id_rsa
GIT_SYNC_REPO_URL=git@github.com:your-org/your-repo.git
```

---

## Post-Sync Hook

Place a script at `.airflow/post_sync.sh` in your target repo. It will be executed automatically after each successful sync. Useful for:

- Reloading configurations
- Sending Slack notifications
- Triggering downstream DAGs via the Airflow REST API

```bash
#!/usr/bin/env bash
# .airflow/post_sync.sh
echo "Sync complete! Branch: $(git rev-parse --abbrev-ref HEAD)"
```

---

## Project Structure

```
airflow-git-sync/
├── dags/
│   └── git_sync_dag.py       # Main DAG
├── docker/
│   └── Dockerfile            # Custom Airflow image with git + ssh
├── scripts/
│   ├── entrypoint.sh         # Container entrypoint (SSH key permissions)
│   └── init_connections.sh   # Airflow Connections setup (runs once)
├── tests/
│   └── test_git_sync_dag.py  # Pytest DAG tests
├── .env.example
├── .gitignore
├── docker-compose.yml
├── requirements.txt
└── README.md
```

---

## Running Tests

```bash
pip install apache-airflow pytest
pytest tests/ -v
```

---

## Customising the Schedule

Edit `schedule_interval` in `dags/git_sync_dag.py`:

| Value | Meaning |
|---|---|
| `*/15 * * * *` | Every 15 minutes |
| `@hourly` | Every hour |
| `@daily` | Daily at midnight |
| `0 */6 * * *` | Every 6 hours |
