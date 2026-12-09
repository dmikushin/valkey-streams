Third-party code shared by the server and the client builds.

* **jemalloc** - the server's allocator (still `server/deps/jemalloc` until it
  becomes the submodule `third_party/jemalloc`).
* **libvalkey** - the C client library, a git submodule of
  https://github.com/dmikushin/libvalkey (branch `main` = upstream
  valkey-io/libvalkey release 0.5.0). valkey-cli links a copy built with
  Valkey's sds (`libvalkey-for-cli.cmake`); the libvalkey installed for C and
  C++ programs is a complete build of the same sources with its own sds
  (`client/CMakeLists.txt`). Update: `git -C third_party/libvalkey fetch` and
  check out the new release, then commit the submodule pointer.
* **linenoise** - the readline replacement of valkey-cli, unmodified upstream
  sources plus a `CMakeLists.txt`. Update by replacing `linenoise.[ch]`.
* **gtest-parallel** - runs the server's googletest unit tests in parallel,
  imported from https://github.com/google/gtest-parallel at upstream commit
  `cd488bd`. Update by replacing the directory with a newer checkout (without
  its `.git`) and noting the commit here.

After cloning: `git submodule update --init`.
