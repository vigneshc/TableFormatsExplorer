#!/usr/bin/env bash

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
JAVA_HOME_DEFAULT="/usr/local/sdkman/candidates/java/21.0.9-ms"

export JAVA_HOME="${JAVA_HOME:-$JAVA_HOME_DEFAULT}"
export PATH="$JAVA_HOME/bin:$PATH"

cd "$ROOT_DIR"

mvn -f iceberg-java/pom.xml -q exec:java -Dexec.args="$*"