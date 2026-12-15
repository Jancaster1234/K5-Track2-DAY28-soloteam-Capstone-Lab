# Chạy với nhiều mô hình (2026-12-15, giờ UTC)

Đổi `LLM_MODEL` trong `.llm.env`, khởi động lại LiteLLM, chạy `tests/acceptance.py` (10 case) và `tests/variants.py` (9 biến thể).

| Mô hình | Bộ chấp nhận 10 case | Bộ biến thể 9 case |
|---|---|---|
| `openai/gpt-4.1-mini` | `20261215T170152Z.json` 10/10 | `variants-20261215T170339Z.json` 8/9 (v3: mô hình hỏi lại lý do viết sau "vì") -> sửa prompt -> `variants-20261215T170546Z.json` 9/9 |
| `openai/gpt-4o-mini` | `20261215T170740Z.json` 10/10 (sau khi sửa prompt) | `variants-20261215T165936Z.json` 9/9, `variants-20261215T170925Z.json` 9/9 |
