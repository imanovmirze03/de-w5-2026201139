#!/bin/bash
set -euo pipefail
cd "$(dirname "$0")"
sid=2026201139
mkdir -p results screenshots .tools
export UV_PYTHON_INSTALL_DIR="$PWD/.tools/python"
export UV_CACHE_DIR="$PWD/.tools/cache"
if [ ! -x .tools/bin/uv ]; then
    python3 -m pip install --target "$PWD/.tools" uv
fi
if [ ! -x .venv/bin/python ]; then
    .tools/bin/uv venv --python 3.12 .venv
fi
source .venv/bin/activate
.tools/bin/uv pip install -r requirements.txt
if /usr/libexec/java_home -v 17 -F >/dev/null 2>&1; then
    export JAVA_HOME="$(/usr/libexec/java_home -v 17 -F)"
else
    export JAVA_HOME="$PWD/.tools/jdk/Contents/Home"
    if [ ! -x "$JAVA_HOME/bin/java" ]; then
        arch=x64
        if [ "$(uname -m)" = arm64 ]; then arch=aarch64; fi
        curl --retry 3 -fL "https://api.adoptium.net/v3/binary/latest/17/ga/mac/$arch/jdk/hotspot/normal/eclipse" -o .tools/java.tar.gz
        mkdir -p .tools/jdk
        tar -xzf .tools/java.tar.gz --strip-components=1 -C .tools/jdk
    fi
fi
export PATH="$JAVA_HOME/bin:$PATH"
export SPARK_LOCAL_IP=127.0.0.1
export PYSPARK_PYTHON="$PWD/.venv/bin/python"
export PYSPARK_SUBMIT_ARGS="--driver-memory 2g pyspark-shell"
{
    echo '$ whoami'
    whoami
    echo '$ date'
    date
    java -version
    python gen_w5.py "$sid"
    python -u main.py "$sid" "${1:-16}"
    echo '$ whoami'
    whoami
    echo '$ date'
    date
    echo "w5_$sid | REPORT.md hazırdır. Terminal pəncərəsinin şəklini screenshots/terminal.png kimi saxla."
} 2>&1 | tee results/terminal.txt
