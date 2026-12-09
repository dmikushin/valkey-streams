Third-party code shared by the server and the client builds.

* **jemalloc** - the server's allocator, a git submodule of
  https://github.com/dmikushin/jemalloc.git, branch `dev` (upstream jemalloc
  dev plus a CMake build that reproduces its configure; see the README there).
  The server builds it with add_subdirectory and the settings it always used:
  prefix `je_`, `lg-quantum` 3 (more small size classes, which suit Valkey's
  data structures), no cache-oblivious alignment, no C++, static only
  (`server/CMakeLists.txt`). Active defragmentation relies on jemalloc's
  `experimental.utilization` mallctl; `allocator_defrag.h` enables it when
  `VALKEY_VENDORED_JEMALLOC` is defined, which the server's CMake does for
  this submodule (the old vendored copy defined it in a patched jemalloc.h).
  Update: fetch and check out a newer `dev` in the submodule, run its
  `scripts/cmake_equivalence.sh` if configure.ac changed, rebuild and run the
  defrag tests (`unit/memefficiency`), commit the submodule pointer.
* **libvalkey** - the C client library, a git submodule of
  https://github.com/dmikushin/libvalkey (branch `main` = upstream
  valkey-io/libvalkey release 0.5.0). Added once with add_subdirectory
  (`libvalkey.cmake`) and built against Valkey's sds from `common/`, as
  upstream Valkey does, for valkey-cli, valkey-router and mailbox-probe; not
  installed. Embedders build the submodule on its own (README.md). Update: `git -C third_party/libvalkey fetch` and
  check out the new release, then commit the submodule pointer.
* **linenoise** - the readline replacement of valkey-cli, unmodified upstream
  sources plus a `CMakeLists.txt`. Update by replacing `linenoise.[ch]`.
* **gtest-parallel** - runs the server's googletest unit tests in parallel,
  imported from https://github.com/google/gtest-parallel at upstream commit
  `cd488bd`. Update by replacing the directory with a newer checkout (without
  its `.git`) and noting the commit here.

After cloning: `git submodule update --init`.
