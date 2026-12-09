This directory contains the server's bundled dependencies, except for the libc
that should be provided by the operating system. The client's dependencies are
in `client/deps`.

* **Jemalloc** is our memory allocator, used as replacement for libc malloc on Linux by default. It has good performances and excellent fragmentation behavior. This component is upgraded from time to time.
* **gtest-parallel** is a script for running googletest tests in parallel.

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

gtest-parallel
---

The `server/deps/gtest-parallel` directory is imported from the upstream
https://github.com/google/gtest-parallel repository as a subtree snapshot (not a real Git subtree).

Current upstream version:
- Upstream commit: `cd488bd` (from google/gtest-parallel)

Updating gtest-parallel

Run the following from the repository root.

1. Add the remote and fetch upstream:
   ```sh
   git remote add gtest-parallel https://github.com/google/gtest-parallel.git
   git fetch gtest-parallel master
   ```

2. Remove any previous import and commit (commit A):
   ```sh
   rm -rf server/deps/gtest-parallel
   ```

3. Update the subtree from upstream:
   ```sh
   git subtree add --prefix=server/deps/gtest-parallel gtest-parallel master --squash
   ```

4. Reset back to commit A with proper sign-off:
   ```sh
   git reset --soft <commit-A-hash>
   ```

5. Commit the changes.
