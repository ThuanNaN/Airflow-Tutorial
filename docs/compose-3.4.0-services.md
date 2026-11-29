# Official Airflow 3.4.0 docker-compose: service list

- Source: https://airflow.apache.org/docs/apache-airflow/3.4.0/docker-compose.yaml
- Fetched: 2026-11-29 with a web-fetch tool and read in full. The file was NOT downloaded into this repo and `docker compose` was NOT run.
- Everything below is "from the 3.4.0 compose file, not run". Nothing here was executed or verified against a running stack.
- The file's header comment says this configuration is for local development and must not be used in production (the fetch tool's summary quoted: "This configuration is for local development. Do not use it in a production deployment.").

## Shared settings (`x-airflow-common`, from the 3.4.0 compose file, not run)

- Image: `${AIRFLOW_IMAGE_NAME:-apache/airflow:3.4.0}`
- `env_file`: `${ENV_FILE_PATH:-.env}`
- Executor: `AIRFLOW__CORE__EXECUTOR: CeleryExecutor`
- Auth manager: `AIRFLOW__CORE__AUTH_MANAGER: airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager`
- Metadata DB: `AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: postgresql+psycopg://airflow:airflow@postgres/airflow`
- Celery: `AIRFLOW__CELERY__RESULT_BACKEND: db+postgresql+psycopg://airflow:airflow@postgres/airflow`, `AIRFLOW__CELERY__BROKER_URL: redis://:@redis:6379/0`
- Other: `AIRFLOW__CORE__FERNET_KEY: ${FERNET_KEY}`, `AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION: 'true'`, `AIRFLOW__CORE__LOAD_EXAMPLES: 'true'`, `AIRFLOW__CORE__EXECUTION_API_SERVER_URL: 'http://airflow-apiserver:8080/execution/'`, `AIRFLOW__API_AUTH__JWT_SECRET: ${AIRFLOW__API_AUTH__JWT_SECRET:-airflow_jwt_secret}`, `AIRFLOW__API_AUTH__JWT_ISSUER: ${AIRFLOW__API_AUTH__JWT_ISSUER:-airflow}`, `AIRFLOW__SCHEDULER__ENABLE_HEALTH_CHECK: 'true'`, `_PIP_ADDITIONAL_REQUIREMENTS: ${_PIP_ADDITIONAL_REQUIREMENTS:-}`, `AIRFLOW_CONFIG: '/opt/airflow/config/airflow.cfg'`
- Volumes (host `${AIRFLOW_PROJ_DIR:-.}` to container): `dags` -> `/opt/airflow/dags`, `logs` -> `/opt/airflow/logs`, `config` -> `/opt/airflow/config`, `plugins` -> `/opt/airflow/plugins`
- User: `"${AIRFLOW_UID:-50000}:0"`
- Default `depends_on` for Airflow services: `redis` and `postgres`, both `condition: service_healthy`
- Named volume: `postgres-db-volume`

## Services (names exactly as in the file)

| Service | Image | Command | Health check | Purpose (from command/healthcheck) | Published ports |
|---|---|---|---|---|---|
| `postgres` | `postgres:16` | (image default) | `pg_isready -U airflow` | Metadata database (`POSTGRES_USER/PASSWORD/DB` all `airflow`) | none |
| `redis` | `redis:7.2-bookworm` | (image default) | `redis-cli ping` | Celery message broker; `expose: 6379` only | none (exposed to the compose network only) |
| `airflow-apiserver` | common image | `api-server` | `curl --fail http://localhost:8080/api/v2/monitor/health` | API server / UI | `8080:8080` |
| `airflow-scheduler` | common image | `scheduler` | `airflow jobs check --job-type SchedulerJob --hostname "$${HOSTNAME}"` | Scheduler | none |
| `airflow-dag-processor` | common image | `dag-processor` | `airflow jobs check --job-type DagProcessorJob --hostname "$${HOSTNAME}"` | DAG processor | none |
| `airflow-worker` | common image | `celery worker` | `celery ... inspect ping -d "celery@$${HOSTNAME}"` (tries `airflow.providers.celery.executors.celery_executor.app`, falls back to `airflow.executors.celery_executor.app`) | Celery worker (extra env `DUMB_INIT_SETSID: "0"`) | none |
| `airflow-triggerer` | common image | `triggerer` | `airflow jobs check --job-type TriggererJob --hostname "$${HOSTNAME}"` | Triggerer (deferrable operators) | none |
| `airflow-init` | common image, `user: "0:0"` | `entrypoint: /bin/bash`, a long `-c` script | none | One-shot initialisation (see below) | none |
| `airflow-cli` | common image | `bash -c airflow` | none | Debug CLI; only started with profile `debug` | none |
| `flower` | common image | `celery flower` | `curl --fail http://localhost:5555/` | Celery monitoring UI; only started with profile `flower` | `5555:5555` |

`restart: always` is set on postgres, redis, airflow-apiserver, airflow-scheduler, airflow-dag-processor, airflow-worker, airflow-triggerer and flower.

## Startup ordering (`depends_on`, from the 3.4.0 compose file, not run)

- `airflow-apiserver`, `airflow-scheduler`, `airflow-dag-processor`, `airflow-triggerer` and `flower`: the common `redis` + `postgres` (healthy) plus `airflow-init` with `condition: service_completed_successfully`.
- `airflow-worker`: common dependencies, plus `airflow-apiserver` with `condition: service_healthy`, plus `airflow-init` `service_completed_successfully`.
- `airflow-init` itself has no extra `depends_on`; it inherits `redis` and `postgres` with `condition: service_healthy` from `x-airflow-common`.
- `airflow-cli`: only the common `redis` + `postgres` dependencies.

## `airflow-init` (from the 3.4.0 compose file, not run)

Environment: the common env plus `_AIRFLOW_DB_MIGRATE: 'true'`, `_AIRFLOW_WWW_USER_CREATE: 'true'`, `_AIRFLOW_WWW_USER_USERNAME: ${_AIRFLOW_WWW_USER_USERNAME:-airflow}`, `_AIRFLOW_WWW_USER_PASSWORD: ${_AIRFLOW_WWW_USER_PASSWORD:-airflow}`, `_PIP_ADDITIONAL_REQUIREMENTS: ''`. Its shell script (as written in the file): warns if `AIRFLOW_UID` is unset; checks available memory (< 4000 MB), CPUs (< 2) and disk (< 10 GB) and prints warnings; creates `/opt/airflow/{logs,dags,plugins,config}`; runs `/entrypoint airflow version` and `/entrypoint airflow config list`; and `chown`s `/opt/airflow` and the four shared folders to `${AIRFLOW_UID:-50000}:0`.

## Default credentials and configurable variables

- Web login: `_AIRFLOW_WWW_USER_USERNAME` / `_AIRFLOW_WWW_USER_PASSWORD`, both default to `airflow`.
- Variables referenced with defaults: `AIRFLOW_IMAGE_NAME` (default `apache/airflow:3.4.0`), `AIRFLOW_UID` (default `50000`), `AIRFLOW_PROJ_DIR` (default `.`), `ENV_FILE_PATH` (default `.env`), `AIRFLOW__API_AUTH__JWT_SECRET` (default `airflow_jwt_secret`), `AIRFLOW__API_AUTH__JWT_ISSUER` (default `airflow`), `_PIP_ADDITIONAL_REQUIREMENTS` (default empty).
- `FERNET_KEY` has no default in the file (`${FERNET_KEY}`).

## Observations relevant to the course (from reading the file only)

- The API/UI service is named `airflow-apiserver` (no hyphen between "api" and "server"), while the command is `api-server`. There is no `airflow-webserver` service.
- Executor is CeleryExecutor with Redis and Postgres, not the LocalExecutor used by the tutorial image tests in this repo.
- `AIRFLOW__CORE__LOAD_EXAMPLES` is `'true'` in this file.
- Ports published to the host: `8080` (api server) and `5555` (flower, profile `flower` only). Redis and Postgres are not published.
