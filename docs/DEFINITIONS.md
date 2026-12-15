# Định nghĩa chỉ số (nhóm soloteam)

Các định nghĩa dưới đây được dùng **nhất quán** ở Gold (`gold/account_facts`, `gold/region_summary`),
bảng phục vụ `serving.account_features`, công cụ MCP `query_gold` và câu trả lời của agent.
Mã nguồn: `services/pipeline/app/steps.py` (hàm `gold`).

| Chỉ số | Định nghĩa |
|---|---|
| Đơn "xác nhận" | đơn có `status IN ('confirmed','paid')` — đơn đã thanh toán chắc chắn đã được xác nhận trước đó, nên tính cả hai; `draft` không tính |
| `confirmed_orders` | số đơn xác nhận của khách |
| `confirmed_total_vnd` (doanh thu đã xác nhận) | tổng `amount_vnd` của các đơn xác nhận |
| `paid_orders` | số đơn `status = 'paid'` (dùng cho điều kiện nâng hạn mức DOC-CREDIT-01) |
| `open_requests` | số yêu cầu hạn mức `status = 'submitted'` (chưa duyệt/từ chối) |
| `credit_vnd` | hạn mức hiện tại lấy từ `silver/accounts` (bản mới nhất theo khóa) |
| `gold_version` | phiên bản Delta của `gold/account_facts` **đã công bố** (ghi trong `manifests/latest.json`). Gold chỉ ghi phiên bản mới khi nội dung thay đổi (so băm nội dung), nên chạy lại pipeline không làm tăng version |
| `published_at` | thời điểm bước `publish` công bố phiên bản Gold đó |
| `cdc_delay_seconds` | `now - source_ms` của sự kiện CDC mới nhất vào Bronze (thời điểm commit ở Postgres -> Bronze) |

Khách bị xóa ở nguồn (`op = d`) biến mất khỏi Silver và Gold ở lần công bố kế tiếp; tombstone bị bỏ qua.

## Trần hạn mức theo phân khúc

`sme` 400.000.000 · `mid` 2.000.000.000 · `enterprise` 10.000.000.000 VND — nguồn duy nhất là
`services/pipeline/contracts/silver.yaml` (`segment_caps`), khớp tài liệu DOC-CREDIT-02.
Vi phạm trần -> kiểm tra `accounts_credit_within_segment_cap` fail -> bước `contract` trả 422 -> Gold không công bố.

## Yêu cầu nâng hạn mức do agent tạo

- `idempotency_key = "agent-" + sha256(sub | account_id | requested_vnd)[:40]`: cùng người, cùng khách, cùng số tiền
  -> cùng khóa -> cùng `request_id`, không tạo dòng thứ hai (kể cả gửi lại trong luồng hội thoại khác).
  Lý do không đưa `reason`/`thread_id` vào khóa: mô hình có thể diễn đạt lại lý do khi người dùng "gửi lại".
- `request_id = "R-" + 10 chữ số` suy ra từ khóa (xác định), `status = 'submitted'`.
- Lệnh ghi chỉ chạy **sau** khi analyst/admin duyệt (`POST /chat/resume`); nó dùng JWT của người duyệt, nên
  `created_by` = `sub` của người duyệt. Luồng hội thoại thuộc về một người (khóa `sub:thread_id`), nên người
  duyệt là chủ luồng có vai trò analyst/admin; viewer duyệt -> 403, người khác mở luồng -> 404. Cột `approved_by` để dành cho bước duyệt nghiệp vụ sau này (đổi
  `submitted` -> `approved/rejected`), agent không ghi cột này.
