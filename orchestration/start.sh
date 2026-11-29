#!/bin/bash
# start.sh — 이 프로젝트(GA4 파이프라인) 전용 Airflow를 띄웁니다.
#
# airflow standalone 방식입니다.
#  - Airflow 홈을 이 폴더의 .airflow/ 안에 둡니다
#  - DAG 폴더는 orchestration/dags 입니다
#  - 포트는 8091 입니다
#  - 설정(GCP_PROJECT, GA4_DATASET, FAMILY_SERVER_URL, FAMILY_API_KEY)은 저장소 루트의 .env 에서 읽습니다
#
# 사용법 (orchestration 폴더에서):
#   uv sync            # 처음 한 번 (.venv 만들고 Airflow 설치)
#   chmod +x start.sh  # 처음 한 번
#   ./start.sh         # 종료는 Ctrl+C
#
# 인증: dbt와 BigQuery 센서는 지금 gcloud 로그인(ADC)을 그대로 씁니다.
#   만료되면 터미널에서 `gcloud auth application-default login` 을 다시 실행하세요.

set -e

ORCH_ROOT="$(cd "$(dirname "$0")" && pwd)"
REPO_ROOT="$(cd "${ORCH_ROOT}/.." && pwd)"

if [ -f "${REPO_ROOT}/.env" ]; then
    set -a; . "${REPO_ROOT}/.env"; set +a
fi
: "${GCP_PROJECT:?GCP_PROJECT 가 없습니다. 저장소 루트의 .env 를 만드세요 (.env.example 참고)}"
: "${GA4_DATASET:?GA4_DATASET 가 없습니다. 저장소 루트의 .env 를 만드세요 (.env.example 참고)}"

VENV_BIN="${ORCH_ROOT}/.venv/bin"
if [ ! -f "${VENV_BIN}/airflow" ]; then
    echo "ERROR: Airflow가 .venv에 없습니다. orchestration 폴더에서 먼저 실행하세요:" >&2
    echo "         uv sync" >&2
    exit 1
fi
export PATH="${VENV_BIN}:${PATH}"

export AIRFLOW_HOME="${ORCH_ROOT}/.airflow"
export AIRFLOW__CORE__DAGS_FOLDER="${ORCH_ROOT}/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
# DAG가 가져다 쓰는 공용 코드(include/ga4_pipeline)를 import 할 수 있게 한다
export PYTHONPATH="${ORCH_ROOT}/include${PYTHONPATH:+:${PYTHONPATH}}"
export AIRFLOW__API__PORT=8091
export AIRFLOW__CORE__EXECUTION_API_SERVER_URL="http://localhost:8091/execution/"

# GA4 테이블 센서가 쓰는 Google 연결. 값이 비어 있으면 gcloud 로그인(ADC)을 씁니다.
export AIRFLOW_CONN_GOOGLE_CLOUD_DEFAULT="google-cloud-platform://"

# DAG가 읽는 경로 (필요하면 여기서 바꾸세요)
export GA4_PROJECT_DIR="${REPO_ROOT}/analytics_ga4"
export DBT_BIN="${DBT_BIN:-$HOME/.venvs/dbt-ga4/bin/dbt}"

# 로컬 전용 로그인(admin/admin). 이 포트를 밖으로 열지 마세요.
PW_FILE="${AIRFLOW_HOME}/simple_auth_manager_passwords.json.generated"
mkdir -p "${AIRFLOW_HOME}"
if [ ! -f "${PW_FILE}" ]; then
    echo '{"admin": "admin"}' > "${PW_FILE}"
fi

echo "Airflow standalone 시작"
echo "   AIRFLOW_HOME   = ${AIRFLOW_HOME}"
echo "   DAGS_FOLDER    = ${AIRFLOW__CORE__DAGS_FOLDER}"
echo "   GA4_PROJECT_DIR= ${GA4_PROJECT_DIR}"
echo "   DBT_BIN        = ${DBT_BIN}"
echo "   UI             = http://localhost:8091   (admin / admin)"
echo "   종료           = Ctrl+C"
echo ""

airflow standalone
