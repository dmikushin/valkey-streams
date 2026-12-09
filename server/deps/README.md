This directory contains the server's bundled jemalloc. The other third-party
code (libvalkey, linenoise, gtest-parallel) is in `third_party/`, shared by the
server and the client.

* **Jemalloc** is our memory allocator, used as replacement for libc malloc on Linux by default. It has good performances and excellent fragmentation behavior. This component is upgraded from time to time.

How to upgrade the above dependencies
===

Jemalloc
---

Jemalloc is used mostly unmodified from upstream. Active defragmentation relies
on jemalloc's native API rather than custom source patches (those were removed).
The only source-level modification is in `include/jemalloc/jemalloc.sh`, which
defines the `VALKEY_VENDORED_JEMALLOC` macro so Valkey can detect the vendored
copy at build time. A `CMakeLists.txt` is added for the Valkey build system.

We change Jemalloc settings via the `configure` script using the
`--with-lg-quantum` option, setting it to the value of 3 instead of 4. This
provides us with more size classes that better suit the Valkey data structures,
in order to gain memory efficiency.

#### Updating/upgrading jemalloc

The jemalloc directory is pulled as a subtree from the upstream jemalloc github repo. To update it you should run from the project root:

1. `git subtree pull --prefix server/deps/jemalloc https://github.com/jemalloc/jemalloc.git <version-tag> --squash`<br>
This should hopefully merge the local changes into the new version.
2. In case any conflicts arise you'll need to resolve them and commit.
3. Reconfigure jemalloc:<br>
```sh
rm server/deps/jemalloc/VERSION server/deps/jemalloc/configure
cd server/deps/jemalloc
./autogen.sh --with-version=<version-tag>-0-g0
```
4. Update jemalloc's version in `server/deps/jemalloc/CMakeLists.txt`: search for "`--with-version=<old-version-tag>-0-g0`" and update it accordingly.
5. Commit the changes (VERSION,configure,CMakeLists.txt).
