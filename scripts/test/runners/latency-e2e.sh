#!/bin/sh
set -eu

repo_root=$(CDPATH= cd -- "$(dirname -- "$0")/../../.." && pwd)
cd "$repo_root/apps/web-demo"

node test/e2e/latency-e2e.mjs
