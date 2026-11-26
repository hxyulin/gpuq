#!/bin/sh
# Starts the simulation container: Debian with procps and a fake nvidia-smi.
set -e
cd "$(dirname "$0")"
docker rm -f gpuq-sim > /dev/null 2>&1 || true
docker run -d --name gpuq-sim debian:stable-slim sleep infinity > /dev/null
docker exec gpuq-sim sh -c 'apt-get update -qq && apt-get install -y -qq procps > /dev/null'
docker cp nvidia-smi gpuq-sim:/usr/local/bin/nvidia-smi
echo "gpuq-sim is up; run: cargo run -- serve --config sim/hosts.toml --state target/sim-state"
