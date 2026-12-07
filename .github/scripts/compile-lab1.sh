#!/usr/bin/env bash
# Compile the Lab 1 Hadoop/HBase Java sources against the versions named in
# the lab handout (Java 8, Hadoop 2.9.0, HBase 1.2.6). Compilation only: no
# HDFS, HBase or YARN services are started.
# Usage (from the repository root): .github/scripts/compile-lab1.sh
set -euo pipefail

repo_root="$(pwd)"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

# Throwaway sbt build used only to resolve the dependency classpath.
mkdir -p "$work/deps/project" "$work/classes"
echo "sbt.version=1.2.3" > "$work/deps/project/build.properties"
cat > "$work/deps/build.sbt" <<'SBT'
autoScalaLibrary := false
libraryDependencies ++= Seq(
  "org.apache.hadoop" % "hadoop-client" % "2.9.0",
  "org.apache.hbase" % "hbase-common" % "1.2.6",
  "org.apache.hbase" % "hbase-client" % "1.2.6",
  "org.apache.hbase" % "hbase-server" % "1.2.6"
)
SBT

classpath="$(cd "$work/deps" && sbt -batch -error 'export Compile/dependencyClasspath' | tail -n 1)"
if [[ "$classpath" != *hbase-common-1.2.6.jar* ]]; then
  echo "Could not resolve the Hadoop/HBase classpath" >&2
  exit 1
fi

cd "$repo_root/lab1/src"
javac -cp "$classpath" -d "$work/classes" \
  wordcount/WordCount.java topten/TopTen.java hbase/HBaseMapReduce.java
echo "Compiled $(find "$work/classes" -name '*.class' | wc -l | tr -d ' ') class files from lab1/src"
