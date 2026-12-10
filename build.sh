#!/bin/sh
# Builds target/llm-stream-sampler-1.0.0.jar with the JDK only (no Maven).
# Usage:  ./build.sh [/path/to/apache-jmeter-5.6.3] [--install]
#   The JMeter path defaults to $JMETER_HOME.
#   --install copies the jar into <JMeter>/lib/ext
set -e

JMETER_DIR="${JMETER_HOME:-}"
INSTALL=0
for arg in "$@"; do
    case "$arg" in
        --install) INSTALL=1 ;;
        *) JMETER_DIR="$arg" ;;
    esac
done
[ -n "$JMETER_DIR" ] || { echo "Give the JMeter path or set JMETER_HOME" >&2; exit 1; }
CORE="$JMETER_DIR/lib/ext/ApacheJMeter_core.jar"
[ -f "$CORE" ] || { echo "Not a JMeter installation (no lib/ext/ApacheJMeter_core.jar): $JMETER_DIR" >&2; exit 1; }

cd "$(dirname "$0")"
JAR=llm-stream-sampler-1.0.0.jar
rm -rf target
mkdir -p target/classes/META-INF

SEP=":"
case "$(uname -s)" in MINGW*|MSYS*|CYGWIN*) SEP=";" ;; esac

find src/main/java -name '*.java' > target/sources.txt
javac --release 11 -encoding UTF-8 -Xlint:all,-serial,-processing,-path \
      -cp "$CORE$SEP$JMETER_DIR/lib/*" -d target/classes @target/sources.txt
cp -R src/main/resources/. target/classes/
cp LICENSE target/classes/META-INF/
jar --create --file "target/$JAR" -C target/classes .
echo "Built target/$JAR"

if [ "$INSTALL" = 1 ]; then
    cp "target/$JAR" "$JMETER_DIR/lib/ext/"
    echo "Installed into $JMETER_DIR/lib/ext (restart JMeter)"
fi
