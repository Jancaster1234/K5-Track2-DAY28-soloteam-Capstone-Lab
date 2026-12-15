#!/usr/bin/env bash
# Sinh .env với secret ngẫu nhiên (chỉ khi chưa có). Chạy lại không đổi giá trị cũ;
# biến mới thêm vào .env.example sẽ được bổ sung.
set -euo pipefail
cd "$(dirname "$0")/.."

ENV_FILE=.env
touch "$ENV_FILE"
chmod 600 "$ENV_FILE" 2>/dev/null || true

hex() { openssl rand -hex "${1:-16}"; }
fernet() { openssl rand -base64 32 | tr '+/' '-_'; }

value_for() {
  case "$1" in
    COMPOSE_PROJECT_NAME) echo "vin-day28" ;;
    DATA_SEED) echo "28" ;;
    MINIO_ROOT_USER) echo "day28admin" ;;
    LITELLM_MASTER_KEY|LITELLM_KEY_*) echo "sk-$(hex 20)" ;;
    LANGFUSE_PUBLIC_KEY) echo "pk-lf-$(hex 16)" ;;
    LANGFUSE_SECRET_KEY) echo "sk-lf-$(hex 16)" ;;
    LANGFUSE_ENCRYPTION_KEY) hex 32 ;;
    AIRFLOW_FERNET_KEY) fernet ;;
    *) hex 16 ;;
  esac
}

added=0
while IFS= read -r line; do
  [[ "$line" =~ ^([A-Z][A-Z0-9_]*)= ]] || continue
  name="${BASH_REMATCH[1]}"
  [[ "$name" == LLM_* ]] && continue
  if ! grep -q "^${name}=" "$ENV_FILE"; then
    echo "${name}=$(value_for "$name")" >> "$ENV_FILE"
    added=$((added + 1))
  fi
done < .env.example

echo "init-env: .env sẵn sàng (${added} biến mới)."

if [ ! -f .llm.env ]; then
  echo "CẢNH BÁO: chưa có .llm.env. Sao chép .llm.env.example -> .llm.env và điền LLM_MODEL, LLM_API_KEY." >&2
  echo "          Hệ thống vẫn dựng được, nhưng agent không gọi được mô hình." >&2
else
  chmod 600 .llm.env 2>/dev/null || true
fi
