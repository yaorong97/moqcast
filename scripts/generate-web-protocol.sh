#!/bin/sh
set -eu

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
repo_root=$(CDPATH= cd -- "$script_dir/.." && pwd)

node_major=$(node -p "process.versions.node.split('.')[0]")
if [ "$node_major" -lt 20 ]; then
    echo "protocol generation requires Node.js 20 or newer (current: $(node --version))" >&2
    exit 1
fi

cd "$repo_root"
cargo run -p moqcast-protocol-schema -- schemas/protocol/v1
npm --prefix packages/web-sdk run generate:protocol
