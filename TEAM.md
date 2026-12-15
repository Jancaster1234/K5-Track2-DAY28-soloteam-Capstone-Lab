# TEAM

| Họ tên | MSSV | GitHub | Vai chính | Vai phụ |
|---|---|---|---|---|
| Bùi Phan Thanh Phúc | 2A202603981 | [Jancaster1234](https://github.com/Jancaster1234) | Platform, Data, Gateway/Tools, Agent, Observability | Tích hợp/Báo cáo |

Nhóm **soloteam** có 1 thành viên nên một người đảm nhận mọi vai. Công việc được chia theo vai thành từng commit
trên nhánh `feat/platform` (Hạ tầng -> Dữ liệu -> Gateway/Tools -> Agent -> Quan sát -> Kiểm thử/Báo cáo) rồi hợp nhất vào `main`
bằng Pull Request.

Vai gợi ý (nhóm 3 người gộp bớt, nhóm 6 người tách riêng):
- **Platform**: compose, mạng, volume, healthcheck, `make up`, secret/env.
- **Data**: Postgres, dữ liệu mẫu, Debezium, Kafka, Airflow, Delta, contract, lineage, Qdrant.
- **Gateway/Tools**: LiteLLM, JWT/RBAC, 3 MCP server, A2A research agent.
- **Agent**: Agent API, bộ nhớ, duyệt người, idempotency, prompt, sandbox-runner.
- **Observability**: Prometheus, SLO, Grafana, Langfuse, bộ test chấp nhận.
- **Tích hợp/Báo cáo** (nhóm lớn): `make up`/`make test`, báo cáo, demo.
