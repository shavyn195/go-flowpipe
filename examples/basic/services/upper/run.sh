#!/bin/bash
# flowpipe basic example - uppercase service
# 从 stdin 读取，转大写输出
set -e

while [[ $# -gt 0 ]]; do
  case "$1" in
    --text) TEXT="$2"; shift 2 ;;
    *) shift ;;
  esac
done

if [ -n "$TEXT" ]; then
  echo "$TEXT" | tr '[:lower:]' '[:upper:]'
else
  cat | tr '[:lower:]' '[:upper:]'
fi
