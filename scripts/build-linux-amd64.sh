#!/bin/sh
set -eu

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
project_dir=$(CDPATH= cd -- "$script_dir/.." && pwd)
output_dir=${OUTPUT_DIR:-"$project_dir/dist"}
mkdir -p "$output_dir"
cd "$project_dir"
CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -buildvcs=false -ldflags='-s -w' -o "$output_dir/agnigate-agent-linux-amd64" ./cmd/agent
printf 'Built %s\n' "$output_dir/agnigate-agent-linux-amd64"
