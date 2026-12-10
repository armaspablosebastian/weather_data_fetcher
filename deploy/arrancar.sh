#!/usr/bin/env bash
# Arranca el fetcher (main_neon.py) y lo reinicia si se cae. Pensado para el "Container Start
# Command" de RunPod, con el repo en el volumen persistente (/workspace/fetcher):
#
#   bash -c "nohup bash /workspace/fetcher/deploy/arrancar.sh >> /workspace/fetcher.log 2>&1 & /start.sh"
#
# Todo lo que necesita para volver a arrancar vive al lado del repo (uv, su caché, Python y el
# .venv), así un reinicio del container, que borra todo fuera de /workspace, no lo rompe.
# La conexión a Neon va en postgress.txt en la raíz del repo (una línea postgresql://...), como
# siempre; o en la variable DATABASE_URL.
set -u
cd "$(dirname "$0")/.."
BASE="$(cd .. && pwd)/.uv"
export UV_INSTALL_DIR="$BASE/bin" UV_CACHE_DIR="$BASE/cache" UV_PYTHON_INSTALL_DIR="$BASE/python"
export PATH="$UV_INSTALL_DIR:$PATH"

if ! command -v uv >/dev/null 2>&1; then
    curl -LsSf https://astral.sh/uv/install.sh | env UV_NO_MODIFY_PATH=1 sh
fi
# un .venv cuyo Python quedó fuera del volumen no sirve después de un reinicio: se rehace
if [ -d .venv ] && ! .venv/bin/python -c "" 2>/dev/null; then
    echo "$(date -u +%FT%TZ) .venv roto, se rehace"
    rm -rf .venv
fi
[ -d .venv ] || uv venv -q --python 3.12 --managed-python
uv pip install -q --python .venv/bin/python -r requirements.txt
if ! .venv/bin/python -c "import eccodes" 2>/dev/null; then
    echo "$(date -u +%FT%TZ) falta la librería de ecCodes: se instala con apt"
    apt-get update -qq && apt-get install -y -qq libeccodes0 >/dev/null
fi
if [ ! -f postgress.txt ] && [ -z "${DATABASE_URL:-}" ]; then
    echo "$(date -u +%FT%TZ) falta postgress.txt (o DATABASE_URL) con la conexión a Neon"; exit 1
fi

while true; do
    echo "$(date -u +%FT%TZ) arrancando fetcher"
    .venv/bin/python -u main_neon.py
    echo "$(date -u +%FT%TZ) el fetcher terminó (código $?); reinicio en 30 s"
    sleep 30
done
