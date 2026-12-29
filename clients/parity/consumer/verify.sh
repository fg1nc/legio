#!/usr/bin/env bash
# Run from the repository root after staging the three JARs and installing the server.
set -euo pipefail
: "${JAVA_HOME_17_X64:?Set JAVA_HOME_17_X64 to JDK 17}"
: "${JAVA_HOME_21_X64:?Set JAVA_HOME_21_X64 to JDK 21}"
consumer=clients/parity/consumer
./gradlew :legio-cli:installDist
version=${1:-$(sed -n 's/^version=//p' gradle.properties)}
(
    export JAVA_HOME="$JAVA_HOME_17_X64" PATH="$JAVA_HOME_17_X64/bin:$PATH"
    ./gradlew --no-daemon -p "$consumer" -PlegioVersion="$version" resolveClient
    mvn -B -q -U -f "$consumer/pom.xml" -DlegioVersion="$version" compile \
        org.apache.maven.plugins:maven-dependency-plugin:3.6.1:copy-dependencies
)
java -cp "$consumer/build/classes/java/main:legio-server/build/install/legio-server/lib/*" "$consumer/Members.java"
NUNTIUS_CONSUMER="$consumer" "${LEGIO_PYTHON:-build/python-client/bin/python}" -I clients/parity/server.py -v
