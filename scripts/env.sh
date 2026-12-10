# Source this file: sets up the Go toolchain from the shared env (Go 1.27) and
# keeps the work on the three cores this project may use.
export PATH="$HOME/miniconda3/envs/swecy/bin:$PATH"
export CC=gcc                      # the conda default compiler name is not installed
export CUDA_VISIBLE_DEVICES=""
export GOMAXPROCS=3
export RAFTKV_CORES="${RAFTKV_CORES:-0-2}"
alias gotest='taskset -c $RAFTKV_CORES go test -p 3 -parallel 3'
