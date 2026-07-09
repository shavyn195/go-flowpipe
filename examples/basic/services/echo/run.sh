#!/bin/bash
# flowpipe basic example - echo service
# 接收 --message 参数，打印到 stdout
set -e

while [[ $# -gt 0 ]]; do
  case "$1" in
    --message) MESSAGE="$2"; shift 2 ;;
    *) shift ;;
  esac
done

echo "${MESSAGE:-Hello}"
