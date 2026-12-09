# AGENTS.md

## Scope
- These instructions apply to the entire repository unless a deeper `AGENTS.md` overrides them.

## Repo overview
- This is a minimized Valkey: a server and its client, split into three trees (see "Layout" in `README.md`).
- `server/`: the server sources in `server/src`, unit tests in `server/src/unit`, integration tests in `server/tests`, the server's bundled dependencies in `server/deps`.
- `client/`: `valkey-cli` in `client/src`; `third_party/` (shared by server and client): libvalkey (submodule), linenoise, gtest-parallel.
- `common/`: sources both compile (`common/src`), the command JSON files (`common/commands`) and their generator, the shared CMake modules (`common/cmake/Modules`).
- The build system is CMake: the top-level `CMakeLists.txt` builds both programs; `server/CMakeLists.txt` and `client/CMakeLists.txt` can each be configured on their own.

## Working guidelines
- Keep changes minimal and easy to backport.
- Match the style of the surrounding code instead of introducing new patterns.
- Avoid unrelated refactors in the same change.

## Build
- Default build: `cmake -B build && cmake --build build -j` (server and client, binaries in `build/bin`); `-DBUILD_CLIENT=OFF` / `-DBUILD_SERVER=OFF` builds one of them
- Clean rebuild when build settings or bundled deps change: `rm -rf build && cmake -B build && cmake --build build -j`

## Unit tests
- Unit tests live under `server/src/unit/` and use GoogleTest (gtest/gmock).
- Build and run all unit tests: `cmake -B build -DBUILD_UNIT_GTESTS=yes && cmake --build build -j --target test-unit`
- Unit tests cover data-structure and low-level logic changes.
- A single test filter can be run with: `cmake --build build -j --target valkey-unit-gtests && ./build/bin/valkey-unit-gtests --gtest_filter='<TestSuite>.<TestName>'`
- **Write tests in minimal C++.** GTest provides the test runner, but test code should look like C. No STL containers (`std::vector`, `std::string`, `std::set`), no STL algorithms, no `auto`, no lambdas, no templates, no RAII. Use fixed-size C arrays, `sds`, `qsort`, and explicit types. See `server/src/unit/README.md` for full guidelines and examples.

## Integration tests
- Integration tests live under `server/tests/` and are written in Tcl.
- Run the full integration suite: `cd server && ./runtest` (it tests the binaries in `../build/bin`, or in `$VALKEY_BIN_DIR` if set; some tests run `valkey-cli`, so that directory must hold both binaries).
- Run a single test file: `./runtest --single <path/to/test.tcl>`
- For targeted validation, run the smallest relevant test scope first before broader suites.

## Code style
- Follow the repository conventions described in `DEVELOPMENT_GUIDE.md`.
- Most formatting is enforced by `clang-format`.
- CI uses `clang-format-18` across `*.c`, `*.h`, `*.cpp`, and `*.hpp` files.
- When touching C/C++ sources or headers, run `clang-format-18 -i` on the modified files before finalizing when the tool is available.
- Use comments for non-obvious behavior and rationale, not for restating code.

## Tests
- Code changes should include relevant tests when the repo already has a matching test location.
- Data-structure and low-level logic changes usually belong in `server/src/unit/` (C++ gtest).
- End-to-end behavior changes usually belong in `server/tests/` (Tcl integration tests).
- If behavior or commands change, check whether related documentation also needs updating.

## Files to avoid touching unless required
- Do not commit local runtime artifacts such as `dump.rdb`, `nodes.conf`, `*.log`, or ad hoc cluster directories unless the task explicitly requires them.
- Treat vendored dependency code under `server/deps/` and `third_party/` as special-case changes; modify it only when the task clearly requires it.

## Pull Requests
Always push to the user's fork. Never push to the upstream valkey-io/valkey repository. Never push directly to unstable. If a user fork does not exist, ask the contributor to create one.
