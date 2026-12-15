# Day 28 capstone. Mọi mục tiêu idempotent; chạy lại `make up` trên hệ đang chạy không làm hỏng gì.
SHELL := /bin/bash
PY ?= $(shell python3 -c 'import sys;print(sys.executable)' 2>/dev/null || python -c 'import sys;print(sys.executable)')
DC := docker compose
export MSYS_NO_PATHCONV := 1

.PHONY: llm help init models up test variants load verify stop down clean status logs demo evidence

help:
	@echo "make init | models | up | test | verify | status | stop | down | clean | logs s=<svc> | demo"

init:              ## sinh .env (secret ngẫu nhiên, quyền 600) nếu chưa có
	@bash scripts/init-env.sh

llm:               ## nhập khóa mô hình (.llm.env), khởi động lại LiteLLM, thử chat
	@"$(PY)" scripts/set_llm.py

models:            ## tải mô hình embedding 384 chiều vào ./models (chỉ một lần)
	@bash scripts/models.sh

up: init models    ## dựng toàn bộ hệ thống và chờ sẵn sàng
	@$(DC) up -d --build --remove-orphans
	@"$(PY)" scripts/wait_ready.py

test:              ## bộ test chấp nhận 10 case (gọi /chat thật)
	@"$(PY)" tests/acceptance.py

variants:          ## 9 biến thể (cách hỏi khác, số tiền bằng chữ, gửi lại, tiêm chỉ thị)
	@"$(PY)" tests/variants.py

load:              ## thử tải 20 người đồng thời + chaos (qdrant/kafka/litellm) -> evidence/load-chaos.txt
	@"$(PY)" scripts/loadtest.py --users 20

verify:            ## tự kiểm từng chặng CP1-CP6
	@"$(PY)" scripts/verify.py

status:
	@"$(PY)" scripts/wait_ready.py --status

stop:
	@$(DC) stop

down:
	@$(DC) down --remove-orphans

clean:             ## xóa cả volume (dữ liệu) - dùng để thử "từ máy trống"
	@$(DC) down -v --remove-orphans

logs:
	@$(DC) logs --tail=200 $(s)

demo:              ## kịch bản demo end-to-end
	@"$(PY)" scripts/demo.py
