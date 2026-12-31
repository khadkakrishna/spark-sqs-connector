#!/bin/bash
# Script to run SQS Spark examples using spark-submit

set -e

# Check if spark-submit is available
if ! command -v spark-submit &> /dev/null; then
    echo "Error: spark-submit not found. Please install Apache Spark."
    echo "You can install it via: brew install apache-spark"
    exit 1
fi

# Set Java 11 for consistency
export JAVA_HOME=/opt/homebrew/opt/openjdk@11/libexec/openjdk.jdk/Contents/Home
export PATH=$JAVA_HOME/bin:$PATH

cd "$(dirname "$0")"

# Check if assembly JAR exists
JAR_FILE="target/spark-sqs-connector_2.12-0.1.0-assembly.jar"
if [ ! -f "$JAR_FILE" ]; then
    echo "Assembly JAR not found. Building..."
    mvn -q -DskipTests package
fi

# Default to QuickStart if no class specified
MAIN_CLASS="${1:-com.sqsspark.examples.QuickStart}"
shift || true

echo "Running: $MAIN_CLASS"
echo "Arguments: $@"
echo ""

spark-submit \
  --class "$MAIN_CLASS" \
  --master local[*] \
  --driver-memory 2g \
  "$JAR_FILE" \
  "$@"
