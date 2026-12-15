#!/usr/bin/env bash
# Tải mô hình embedding đa ngôn ngữ 384 chiều vào ./models (một lần). Chạy trong container để máy chủ
# không cần cài gì thêm. vllm-embedding mount thư mục này chỉ đọc và chạy offline.
set -euo pipefail
cd "$(dirname "$0")/.."
MODEL_ID=${EMBED_MODEL_ID:-sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2}
DIR=models/paraphrase-multilingual-MiniLM-L12-v2

if [ -f "$DIR/config.json" ] && [ -f "$DIR/model.safetensors" ]; then
  echo "models: $DIR đã có"
  exit 0
fi
mkdir -p models
echo "models: tải $MODEL_ID -> $DIR"
MSYS_NO_PATHCONV=1 docker run --rm -v "$(pwd)/models:/models" python:3.12-slim sh -c "
  pip install -q --no-cache-dir 'huggingface_hub>=0.30' >/dev/null 2>&1 &&
  python -c \"
from huggingface_hub import snapshot_download
snapshot_download('$MODEL_ID', local_dir='/models/paraphrase-multilingual-MiniLM-L12-v2',
  allow_patterns=['*.json','*.safetensors','*.txt','sentencepiece.bpe.model','tokenizer*','1_Pooling/*'])
print('ok')
\" && chmod -R a+rX /models"
test -f "$DIR/model.safetensors" || { echo "models: tải thất bại" >&2; exit 1; }
echo "models: xong"
