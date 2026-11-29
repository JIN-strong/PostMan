#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p .tools
if [[ -z "${JAVA_HOME:-}" || ! -x "$JAVA_HOME/bin/javac" ]]; then
  if [[ "$(uname -s)" == Darwin && "$(uname -m)" == arm64 ]]; then
    export JAVA_HOME="$PWD/.tools/amazon-corretto-11.jdk/Contents/Home"
    if [[ ! -x "$JAVA_HOME/bin/javac" ]]; then
      curl -fL --retry 3 -C - 'https://corretto.aws/downloads/resources/11.0.33.1.1/amazon-corretto-11.0.33.1.1-macosx-aarch64.tar.gz' -o .tools/jdk11.tar.gz
      tar -xzf .tools/jdk11.tar.gz -C .tools
      rm .tools/jdk11.tar.gz
    fi
  else
    echo 'Set JAVA_HOME to JDK 8 or 11 (JDK 11 recommended).' >&2
    exit 1
  fi
fi
case "$("$JAVA_HOME/bin/javac" -version 2>&1)" in
  "javac 11."*|"javac 1.8."*) ;;
  *) echo 'Set JAVA_HOME to JDK 8 or 11 (JDK 11 recommended).' >&2; exit 1 ;;
esac

fetch_extra() {
  local group="$1" name="$2" version="$3"
  local jar="$name-$version.jar"
  if [[ ! -s ".tools/extra-jars/$jar" ]]; then
    curl -fL --retry 3 "https://repo.maven.apache.org/maven2/$group/$name/$version/$jar" -o ".tools/extra-jars/$jar.part"
    mv ".tools/extra-jars/$jar.part" ".tools/extra-jars/$jar"
  fi
}

if python3 scripts/local.py check-bundle; then
  mkdir -p .tools/extra-jars
  fetch_extra org/scala-lang scala-compiler 2.12.15
  for name in spark-mllib_2.12 spark-mllib-local_2.12 spark-graphx_2.12; do
    fetch_extra org/apache/spark "$name" 3.3.1
  done
else
  maven="$(command -v mvn || true)"
  if [[ -z "$maven" || "$("$maven" -v 2>/dev/null)" != "Apache Maven 3.9.9 "* ]]; then
    maven="$PWD/.tools/apache-maven-3.9.9/bin/mvn"
    if [[ ! -x "$maven" ]]; then
      archive=".tools/apache-maven-3.9.9-bin.tar.gz"
      curl -fL --retry 3 'https://repo.maven.apache.org/maven2/org/apache/maven/apache-maven/3.9.9/apache-maven-3.9.9-bin.tar.gz' -o "$archive"
      python3 - "$archive" <<'PY'
import hashlib
from pathlib import Path
import sys
checksum = 'a555254d6b53d267965a3404ecb14e53c3827c09c3b94b5678835887ab404556bfaf78dcfe03ba76fa2508649dca8531c74bca4d5846513522404d48e8c4ac8b'
if hashlib.sha512(Path(sys.argv[1]).read_bytes()).hexdigest() != checksum:
    sys.exit('Maven 3.9.9 archive checksum mismatch.')
PY
      tar -xzf "$archive" -C .tools
      rm "$archive"
    fi
  fi
  python3 scripts/local.py resolve-dependencies "$maven"
fi
echo 'Ready: python3 scripts/local.py smoke'
