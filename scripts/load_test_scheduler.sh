#!/bin/bash

OUT_DIR="target/out"
mkdir -p "$OUT_DIR"

ENCRYPT_OUT="$OUT_DIR/scheduler_misuse_encrypt_result.txt"
PING_OUT="$OUT_DIR/scheduler_misuse_ping_result.txt"

# Test 1: POST encrypt (50 concurrent, 20s)
hey -c 50 -z 20s -m POST \
  -H "Content-Type: application/json" \
  -d '{"password":"pw","message":"hello"}' \
  "http://localhost:8080/messages?operation=encrypt" > "$ENCRYPT_OUT" 2>&1 &
PID1=$!

# Test 2: GET ping (100 concurrent, 15s)
hey -c 100 -z 15s -m GET "http://localhost:8080/messages/ping" > "$PING_OUT" 2>&1 &
PID2=$!

wait $PID1
STATUS1=$?
wait $PID2
STATUS2=$?

echo "=== Encrypt (POST) exit code: $STATUS1 ==="
cat "$ENCRYPT_OUT"
echo
echo "=== Ping (GET) exit code: $STATUS2 ==="
cat "$PING_OUT"