#!/bin/bash
# Start the BatchDaddy tracker and relay (gRPC + REST)
cd "$(dirname "$0")"
source venv/bin/activate
echo "Starting BatchDaddy tracker + relay..."
echo "  gRPC on :50051"
echo "  REST on :8001"
exec python3 cloud/main.py
