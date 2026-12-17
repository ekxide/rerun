#!/usr/bin/env bash

set -euo pipefail

cd "$(dirname "$0")"

# Benchmark configuration
TRANSPORTS=(grpc iceoryx2)
FPS_VALUES=(unlimited)
IMAGE_SIZES=(1 4)
CAMERA_COUNTS=(1 2 4)

ITERATIONS=1000
REPETITIONS=1

# Output directory
RESULTS_DIR="benchmark_results/$(date +%Y-%m-%d_%H-%M-%S)"

mkdir -p "$RESULTS_DIR"

# Build SDK example once
cargo build --release -p dna --bin dna

TOTAL_RUNS=$((
    ${#TRANSPORTS[@]} *
    ${#FPS_VALUES[@]} *
    ${#IMAGE_SIZES[@]} *
    ${#CAMERA_COUNTS[@]} *
    REPETITIONS
))

CURRENT_RUN=0

for fps in "${FPS_VALUES[@]}"; do
    for size in "${IMAGE_SIZES[@]}"; do
        for cameras in "${CAMERA_COUNTS[@]}"; do
            for ((run=1; run<=REPETITIONS; run++)); do
                for transport in "${TRANSPORTS[@]}"; do

                    CURRENT_RUN=$((CURRENT_RUN + 1))

                    NAME="${transport}_${fps}fps_${size}MiB_${cameras}cam_${ITERATIONS}iter_run${run}"

                    echo "========================================"
                    echo "Benchmark $CURRENT_RUN / $TOTAL_RUNS"
                    echo "$NAME"
                    echo "========================================"

                    # Remove previous CSV files
                    rm -f benchmark.csv
                    rm -f benchmark_throughput.csv

                    # Start benchmark
                    target/release/dna \
                        --transport "$transport" \
                        --benchmark camera \
                        --fps "$fps" \
                        --size "$size" \
                        --cameras "$cameras" \
                        --iterations "$ITERATIONS"

                    # Wait for the Viewer to export both CSV files
                    TIMEOUT=120
                    SECONDS=0

                    while [[ ! -s benchmark.csv || ! -s benchmark_throughput.csv ]]; do
                        if (( SECONDS >= TIMEOUT )); then
                            echo "ERROR: CSV export timed out: $NAME"
                            exit 1
                        fi

                        sleep 1
                    done

                    # Allow CSV export to finish
                    sleep 2

                    # Rename and move benchmark results
                    mv benchmark.csv \
                        "$RESULTS_DIR/${NAME}_latency.csv"

                    mv benchmark_throughput.csv \
                        "$RESULTS_DIR/${NAME}_throughput.csv"

                    # Close Viewer before the next benchmark
                    pkill -x rerun || true

                    sleep 3

                    echo "Benchmark completed: $NAME"

                done
            done
        done
    done
done

echo "========================================"
echo "All benchmarks completed"
echo "Results: $RESULTS_DIR"
echo "========================================"
