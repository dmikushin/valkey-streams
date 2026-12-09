This directory contains all Valkey dependencies, except for the libc that
should be provided by the operating system.

* **Jemalloc** is our memory allocator, used as replacement for libc malloc on Linux by default. It has good performances and excellent fragmentation behavior. This component is upgraded from time to time.
* **libvalkey** is the official C client library for Valkey. It is used by valkey-cli. It is managed in a separate project and updated as needed.
* **linenoise** is a readline replacement. It is developed by the same authors of Valkey but is managed as a separated project and updated as needed.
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

1. `git subtree pull --prefix deps/jemalloc https://github.com/jemalloc/jemalloc.git <version-tag> --squash`<br>
This should hopefully merge the local changes into the new version.
2. In case any conflicts arise you'll need to resolve them and commit.
3. Reconfigure jemalloc:<br>
```sh
rm deps/jemalloc/VERSION deps/jemalloc/configure
cd deps/jemalloc
./autogen.sh --with-version=<version-tag>-0-g0
```
4. Update jemalloc's version in `deps/jemalloc/CMakeLists.txt`: search for "`--with-version=<old-version-tag>-0-g0`" and update it accordingly.
5. Commit the changes (VERSION,configure,CMakeLists.txt).

Libvalkey
---

Libvalkey is used by `valkey-cli`.
The library is built without its own version of the sds and dict type and uses the Valkey provided variant instead.

1. `git subtree pull --prefix deps/libvalkey https://github.com/valkey-io/libvalkey.git <version-tag> --squash`<br>
This should hopefully merge the local changes into the new version.
2. Commit the changes.

Linenoise
---

Linenoise is rarely upgraded as needed. The upgrade process is trivial since
Valkey uses a non modified version of linenoise, so to upgrade just do the
following:

1. Remove the linenoise directory.
2. Substitute it with the new linenoise source tree.

gtest-parallel
---

The `deps/gtest-parallel` directory is imported from the upstream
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
   rm -rf deps/gtest-parallel
   ```

3. Update the subtree from upstream:
   ```sh
   git subtree add --prefix=deps/gtest-parallel gtest-parallel master --squash
   ```

4. Reset back to commit A with proper sign-off:
   ```sh
   git reset --soft <commit-A-hash>
   ```

5. Commit the changes.
