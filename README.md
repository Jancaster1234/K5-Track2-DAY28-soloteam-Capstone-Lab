# Capstone Day 28 · Trợ lý dữ liệu nội bộ — nhóm **soloteam**

Nền tảng "trợ lý dữ liệu nội bộ" chạy bằng Docker Compose trên laptop (22 container): CDC Postgres -> Debezium ->
Kafka -> lakehouse Delta (Bronze/Silver/contract/Gold/publish, Airflow điều phối), tài liệu chính sách -> embedding
-> Qdrant lọc theo vai trò, agent tiếng Việt (FastAPI + LangChain `create_agent`, nhớ hội thoại trong Postgres,
duyệt người trước khi ghi ERP) đi qua LiteLLM gateway tới 3 MCP server, sandbox chạy Python, research-agent A2A,
Prometheus/Grafana/Langfuse.

| Thành viên | MSSV | GitHub | Vai |
|---|---|---|---|
| Bùi Phan Thanh Phúc | 2A202603981 | [Jancaster1234](https://github.com/Jancaster1234) | tất cả (nhóm 1 người) — xem [TEAM.md](TEAM.md) |

Báo cáo: [submission/REPORT.md](submission/REPORT.md) · Bằng chứng: [evidence/](evidence/) ·
Định nghĩa chỉ số: [docs/DEFINITIONS.md](docs/DEFINITIONS.md) · Đề bài: [docs/](docs/), [guides/PHASES.md](guides/PHASES.md),
[tests/ACCEPTANCE.md](tests/ACCEPTANCE.md), [RUBRIC.md](RUBRIC.md)

## Chạy từ máy trống

Cần: Docker (Compose v2) cấp >= 10 GiB RAM, `make`, `bash`, `openssl`, `curl`, Python 3.10+ (chỉ thư viện chuẩn),
~15 GiB đĩa cho image. Khóa mô hình là **của người chạy**: chỉ LiteLLM đọc `.llm.env`.

```bash
git clone https://github.com/Jancaster1234/K5-Track2-DAY28-soloteam-Capstone-Lab.git && cd K5-Track2-DAY28-soloteam-Capstone-Lab
cp .llm.env.example .llm.env && chmod 600 .llm.env   # điền LLM_MODEL (vd anthropic/claude-haiku-4-5) và LLM_API_KEY
make up       # sinh .env (secret ngẫu nhiên), tải mô hình embedding, build, chờ 22 container healthy (~10-20 phút lần đầu)
make test     # 10 case chấp nhận qua /chat thật -> evidence/test-runs/<id>.json
make verify   # tự kiểm CP1-CP6 -> evidence/cp*.txt
make demo     # đổi CRM -> Gold tăng version -> hỏi agent -> tạo yêu cầu (duyệt) -> link trace
```

Cách nhanh để nhập/đổi khóa khi hệ đã chạy: `make llm` (chọn nhà cung cấp, dán khóa ẩn, tự khởi động lại LiteLLM và thử chat).

Mục tiêu khác: `make status` · `make logs s=agent-api` · `make stop` · `make down` · `make clean` (xóa cả volume để thử
lại từ đầu). `make up` idempotent: chạy lại trên hệ đang chạy không làm hỏng dữ liệu. Đổi nhà cung cấp/model chỉ cần sửa
`LLM_MODEL`/`LLM_API_KEY` trong `.llm.env` rồi `docker compose up -d litellm` (mọi service khác gọi alias `llm`).

Thêm: `make variants` (9 biến thể câu hỏi, mô phỏng bộ ẩn) · `make load` (20 người đồng thời + chaos Qdrant/Kafka/LiteLLM).
Đã chạy với `openai/gpt-4o-mini` và `openai/gpt-4.1-mini` (xem [evidence/test-runs/models/](evidence/test-runs/models/)).

Kiến trúc CPU: mọi image đều có bản `amd64` và `arm64` (đã kiểm `docker manifest inspect`, gồm `vllm/vllm-openai-cpu`,
`bitnamilegacy/minio`, `quay.io/debezium/connect`), nên chạy được trên Linux x86, Windows/WSL2 và Mac Apple Silicon.

Windows: chạy trong Git Bash; nếu chưa có `make` thì `choco install make` (hoặc gõ trực tiếp lệnh trong [Makefile](Makefile)).

## Cổng (chỉ bind 127.0.0.1)

| Cổng | Service | Ghi chú |
|---|---|---|
| 28101 | agent-api | `POST /auth/login`, `/chat`, `/chat/resume`, `GET /threads/{id}`, `/tools/call`, `/metrics` |
| 28102 | Airflow | DAG `cdc_pipeline` (mỗi phút), `docs_pipeline` (10 phút); user `admin` / `AIRFLOW_ADMIN_PASSWORD` |
| 28103 / 28104 | MinIO API / console | bucket `lake`, `artifacts`, `langfuse` |
| 28105 | Grafana | dashboard "Day 28 - Trợ lý dữ liệu nội bộ" (`/d/day28-capstone`); `admin` / `GRAFANA_ADMIN_PASSWORD` |
| 28106 | Prometheus | 10 target, luật SLO/alert |
| 28107 | Qdrant | bắt buộc header `api-key` |
| 28108 | LiteLLM | alias `llm`, `embed`; `/mcp` gom 3 MCP server; virtual key có ngân sách |
| 28109 | Langfuse | `admin@day28.local` / `LANGFUSE_ADMIN_PASSWORD` |
| 28111 | research-agent | A2A; agent card công khai, gửi tác vụ cần `A2A_TOKEN` |
| 28112 / 28113 / 28114 | mcp-data / mcp-knowledge / mcp-actions | streamable HTTP `/mcp`, mỗi server tự kiểm JWT |
| 28115 | Kafka Connect (Debezium) | connector `vin-cdc` |
| 28116 | pipeline | API các bước, `/facts/{id}`, `/publication`, `/tables` (bearer `PIPELINE_TOKEN`) |

Nội bộ, không mở cổng: postgres, kafka, vllm-embedding, sandbox-runner, clickhouse, redis, langfuse-worker.

## Người dùng và quyền

Đăng nhập `POST :28101/auth/login {"username","password"}`, mật khẩu trong `.env` (`ANALYST_PASSWORD`, ...).
JWT HS256 (`JWT_SECRET`) dùng chung: agent-api kiểm, rồi chuyển tiếp qua LiteLLM `/mcp` để **từng MCP server tự kiểm lại**.

| Công cụ | viewer | analyst | admin |
|---|:-:|:-:|:-:|
| `read_crm`, `query_gold`, `describe_dataset`, `get_lineage`, `search_documents`, `get_document`, `run_python`, `ask_research_agent` | ✓ | ✓ | ✓ |
| `read_erp` | ✗ | ✓ | ✓ |
| `create_credit_request` (sau khi duyệt) | ✗ | ✓ | ✓ |

Tài liệu có `min_role`; viewer không thấy tài liệu `analyst`/`admin` (lọc ngay trong truy vấn Qdrant).

## Cấu trúc

```
docker-compose.yml        22 service + 4 job một lần (seed, register-cdc, airflow-init, litellm-init)
infra/                    postgres init (vai trò tối thiểu quyền), connector Debezium, LiteLLM, Prometheus (SLO), Grafana
services/pipeline/        bộ sinh dữ liệu xác định, các bước Bronze/Silver/contract/Gold/publish, lineage, embed tài liệu
services/mcp/             1 image, 3 MCP server (SERVER=data|knowledge|actions)
services/agent-api/       FastAPI + LangChain create_agent, checkpoint Postgres, HITL, cổng ý định ghi
services/sandbox-runner/  chạy Python lạ trong container dùng-một-lần: không mạng, read-only, cap_drop ALL, user 65534
services/research-agent/  A2A (a2a-sdk), tra tài liệu qua mcp-knowledge
services/common/          JWT/RBAC dùng chung, MCP client, lọc bí mật khỏi log
airflow/dags/             cdc_pipeline, docs_pipeline
data/docs/policies.json   45 tài liệu chính sách (có 1 tài liệu "độc" để thử prompt injection)
tests/acceptance.py       10 case chấp nhận (chỉ thư viện chuẩn, chọn khách ngẫu nhiên mỗi lần chạy)
scripts/                  init-env, models, wait_ready, verify (CP1-CP6), demo, gen_dashboard
```

## Bí mật

`.env` (sinh bởi `make init`) và `.llm.env` đều trong `.gitignore`, quyền 600. Repo chỉ có `.env.example`,
`.llm.env.example` không giá trị thật. Log các service đi qua bộ lọc che bí mật/JWT; `make test` kiểm log không chứa khóa.
