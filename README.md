# CS 541 MVCC-R project

## How to run benchmark suite
```sh
$ ./bench/run_suite.sh all 3
```
Requires CMake and a C++ compiler that supports C++23 or newer.
If it fails to compile, you may need a newer toolchain.

The full benchmark suite takes a long time to run (45 minutes in our experiment).
To take less time, you can reduce the number of repetitions by changing the `3` in the command to a `1`.
Note that this may make the results less accurate and introduce more noise.

The results will be placed in a subdirectory of `results/`.


## How to run tests

```sh
cmake -S . -B build -DCMAKE_CXX_COMPILER=clang++ -DCMAKE_BUILD_TYPE=Debug
cmake --build build
ctest --test-dir build --output-on-failure
```
Requires the `ctest` tool.


## Differences from Larson et al.
- Fixed set of keys. The keys and their initial values must be created when the
  database is created. Insert/delete operations are not supported.
  - This means phantom detection is not needed.
  - The hash index is replaced with an array indexed by the keys.
- No persistent log storage
- Only serializable isolation level (no read committed, repeatable read, or snapshot isolation)
- Missing garbage collection
- Deadlock detection uses a timeout instead of a wait-for graph.
  - This results in more aborts than are strictly necessary in the case of long read transactions.
