#!/usr/bin/env bash

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
JAVA_HOME_DEFAULT="/usr/local/sdkman/candidates/java/21.0.9-ms"

# Force Java 21: Hadoop's UserGroupInformation requires Subject.getSubject
# (guarded by java.security.manager=allow) which works on Java 21 but not Java 22+.
export JAVA_HOME="$JAVA_HOME_DEFAULT"
export PATH="$JAVA_HOME/bin:$PATH"

cd "$ROOT_DIR"

JAR="$ROOT_DIR/iceberg-java/target/iceberg-java-0.1.0.jar"

# Build the fat JAR if it does not exist yet (or if source is newer)
if [[ ! -f "$JAR" ]]; then
    mvn -f iceberg-java/pom.xml -q package -DskipTests
fi

# Re-enable the deprecated security manager so Hadoop's UserGroupInformation
# can call Subject.getSubject on Java 18+, and open the auth module.
"$JAVA_HOME/bin/java" \
    --add-opens java.base/javax.security.auth=ALL-UNNAMED \
    -Djava.security.manager=allow \
    -jar "$JAR" "$@"