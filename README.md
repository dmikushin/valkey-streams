[![codecov](https://codecov.io/gh/valkey-io/valkey/graph/badge.svg?token=KYYSJAYC5F)](https://codecov.io/gh/valkey-io/valkey)
[![OpenSSF Scorecard](https://api.securityscorecards.dev/projects/github.com/valkey-io/valkey/badge)](https://securityscorecards.dev/viewer/?uri=github.com/valkey-io/valkey)

This project was forked from the open source Redis project right before the transition to their new source available licenses.

This README is just a fast *quick start* document. More details can be found under [valkey.io](https://valkey.io/)

# What is Valkey?

Valkey is a high-performance data structure server that primarily serves key/value workloads.
It supports a wide range of native structures and an extensible plugin system for adding new data structures and access patterns.

# Layout

The repository holds two programs that share one piece of code:

- `server/` is the minimized Valkey server: `server/src` (the server sources
  and its `valkey-check-aof` / `valkey-check-rdb` modes), `server/src/unit`
  (GoogleTest unit tests), `server/tests` (the Tcl integration suite, including
  the mailbox acceptance test `unit/type/stream-mailbox.tcl`), `server/runtest`,
  `server/valkey.conf`, `server/deploy` (systemd units and Debian maintainer scripts packaged by CPack), `server/utils` (test
  certificates, measurement and routing test-bed scripts).
- `client/` is what talks to the server: `client/src` (`valkey-cli`),
  `client/router` (`valkey-router`), `client/cpp` (`vstreams`, the C++
  interface), `client/examples/cpp` (eight examples of it, from a first
  command to an agent started on demand) and `client/tools` (`mailbox-probe`,
  the C end-to-end check and measurement of the mailbox protocol).
- `third_party/` is shared by both: libvalkey (git submodule; the C client
  library that `valkey-cli` uses and that C/C++ programs embed), linenoise (the
  line editor of `valkey-cli`) and gtest-parallel (runs the server's unit
  tests). After cloning: `git submodule update --init`.
- `common/` is the code both compile: data structures (sds, hashtable, adlist),
  the event loop, socket helpers, the allocator wrapper, hashing and CRC
  helpers, the version, and the command table. The command table is defined
  once, in `common/commands/*.json`; the server builds its command dispatch
  table from it and the client its command hints, each generating its own
  `commands.def` with `common/generate-command-code.py` into its build
  directory. `common/cmake` holds the CMake settings both builds share.

The split follows the code: a file is in `common/` only if both programs
compile it. The server build needs only `common/` and `server/`, and the client
build only `common/` and `client/`. The client uses libc malloc, so jemalloc
belongs to the server.

The server's integration suite runs `valkey-cli` as a tool in some tests, so
running the suite needs both binaries, while building the server does not.

# Building Valkey

Valkey is built with CMake (3.24 or newer; 3.25 for the presets) and a C11 compiler. It is
developed and tested on Linux. From the repository root, this builds both the
server and the client:

    % cmake -B build
    % cmake --build build -j

The binaries are placed in `build/bin`: `valkey-server`, `valkey-cli`, and the
`valkey-check-aof` / `valkey-check-rdb` links to `valkey-server`. The default
build type is `Release` (`-O3` with link time optimization, assertions, frame
pointers and debug info kept); pass `-DCMAKE_BUILD_TYPE=Debug` for an
unoptimized build.

`CMakePresets.json` names the usual configurations; each builds into its own
directory (`build`, `build-static`, `build-debug`, `build-asan`):

    % cmake --preset release && cmake --build --preset release
    % cmake --preset debug   && cmake --build --preset debug
    % cmake --preset asan    && cmake --build --preset asan     # AddressSanitizer
    % cmake --preset static  && cmake --build --preset static && cpack --preset static

`static` is the release build for deployment: fully static against musl
(`BUILD_STATIC=ON` with the toolchain file `common/cmake/toolchains/musl.cmake`,
which uses `musl-gcc` when it is installed, otherwise the native compiler of a
musl system), packaged as `build-static/valkey-streams_<version>_<arch>.deb`.
On a host without musl, run the same preset in an Alpine container:

    % docker run --rm -v "$PWD:/src" -w /src alpine:3.21 sh -c 'apk add build-base cmake linux-headers perl python3 git && cmake --preset static && cmake --build --preset static && cpack --preset static'

`-DBUILD_CLIENT=OFF` builds only the server and `-DBUILD_SERVER=OFF` only the
client. Each of `server/` and `client/` can also be configured on its own, and
then pulls in `common/` from next to it:

    % cmake -S server -B build-server
    % cmake -S client -B build-client

Build options, passed as `-D<option>=<value>` when configuring:

- `BUILD_TLS=yes|no` enable TLS support; needs the OpenSSL development
  libraries (e.g. libssl-dev on Debian/Ubuntu). Default: `no`
- `BUILD_MALLOC=jemalloc|libc|tcmalloc|tcmalloc_minimal` choose the server's
  allocator. Default: `jemalloc`, which has proven to fragment less than libc
  malloc
- `BUILD_SANITIZER=address|thread|undefined` build with a sanitizer
- `BUILD_SERVER=ON|OFF`, `BUILD_CLIENT=ON|OFF` build the server, the client.
  Default: both
- `BUILD_STATIC=ON|OFF` link every program with no dynamic loader and no
  shared libraries, so it runs on any Linux, including ones with an old glibc.
  Meant for musl: use the `static` preset. Turns off libsystemd; cannot be
  combined with `BUILD_TLS`. Default: `OFF`
- `BUILD_UNIT_GTESTS=yes|no` also build the `valkey-unit-gtests` executable;
  needs GoogleTest and GoogleMock installed. Default: `no`
- `USE_SYSTEMD=yes|no` systemd supervision support. Default: used when
  libsystemd is found
- `USE_LIBBACKTRACE=yes|no` enhanced stack traces with file names and line
  numbers for all functions (including static ones). Default: `no`
- `CMAKE_INSTALL_PREFIX=/installation/path` install prefix. Default: `/opt/valkey-streams`

CMake caches the options of a build directory in its `CMakeCache.txt`. To
change them, either reconfigure with new `-D` values or delete the build
directory and configure again. Each build configuration can live in its own
directory, e.g. `cmake -B build-tls -DBUILD_TLS=yes`.

To see the full compiler command lines, use:

    % cmake --build build -j --verbose

During configuration CMake writes `build/compile_commands.json`, which many
editors use for code completion (via `clangd`).

## Testing

After building Valkey, it is a good idea to test it. The integration suite
runs from `server/`:

    % cd server
    % ./runtest

The tests use the binaries in `../build/bin`; to test another build directory,
set `VALKEY_BIN_DIR` (absolute, or relative to `server/`), e.g.
`VALKEY_BIN_DIR=../build-tls/bin ./runtest --tls`. It must contain both
`valkey-server` and `valkey-cli`. Unit tests need a build configured with
`-DBUILD_UNIT_GTESTS=yes`:

    % cmake --build build -j --target test-unit

More about running the integration tests can be found in
[server/tests/README.md](server/tests/README.md) and for unit tests, see
[server/src/unit/README.md](server/src/unit/README.md).

## Monotonic clock

By default, Valkey uses the processor's internal instruction clock (TSC on x86,
CNTVCT on ARM) for monotonic time tracking, which provides approximately 3x
faster time access compared to POSIX clock_gettime (~10-30ns vs ~100ns).
This is enabled by default on supported architectures (x86_64 Linux and aarch64)
and automatically falls back to POSIX clock_gettime on unsupported systems.

For more information about processor clock usage, see:
    http://oliveryang.net/2015/09/pitfalls-of-TSC-usage/

To disable the processor clock and force POSIX clock_gettime, use:

    % cmake -B build -DCMAKE_C_FLAGS="-DNO_PROCESSOR_CLOCK"

# Running Valkey

To run Valkey with the default configuration, just type:

    % ./build/bin/valkey-server

If you want to provide your valkey.conf (an annotated example is
`server/valkey.conf`), you have to run it using an additional parameter (the
path of the configuration file):

    % ./build/bin/valkey-server /path/to/valkey.conf

It is possible to alter the Valkey configuration by passing parameters directly
as options using the command line. Examples:

    % ./build/bin/valkey-server --port 9999 --appendonly yes
    % ./build/bin/valkey-server /etc/valkey/6379.conf --loglevel debug

All the options in valkey.conf are also supported as options using the command
line, with exactly the same name.

# Running Valkey with TLS:

## Running manually

To manually run a Valkey server with TLS mode (assuming `server/utils/gen-test-certs.sh`
was invoked from `server/` so sample certificates/keys are available in `server/tests/tls`):

* TLS built-in mode:
    ```
    ./build/bin/valkey-server --tls-port 6379 --port 0 \
        --tls-cert-file ./server/tests/tls/valkey.crt \
        --tls-key-file ./server/tests/tls/valkey.key \
        --tls-ca-cert-file ./server/tests/tls/ca.crt
    ```

Note that you can disable TCP by specifying `--port 0` explicitly.
It's also possible to have both TCP and TLS available at the same time,
but you'll have to assign different ports.

Use `valkey-cli` to connect to the Valkey server:
```
./build/bin/valkey-cli --tls \
    --cert ./server/tests/tls/valkey.crt \
    --key ./server/tests/tls/valkey.key \
    --cacert ./server/tests/tls/ca.crt
```


# Playing with Valkey

You can use valkey-cli to play with Valkey. Start a valkey-server instance,
then in another terminal try the following:

    % ./build/bin/valkey-cli
    valkey> ping
    PONG
    valkey> set foo bar
    OK
    valkey> get foo
    "bar"
    valkey> xadd mbox * from agent-1 body hello
    "1765000000000-0"
    valkey> xlen mbox
    (integer) 1
    valkey>

# Installing Valkey

To install the programs into `/opt/valkey-streams/bin` (the default prefix:
the server lives next to anything else on a host), use:

    % cmake --install build

Use `cmake --install build --prefix /some/other/directory` if you wish to use a
different destination.

libvalkey is added to the build once, with `add_subdirectory`, and linked into
the client programs together with the code of `common/`, whose sds it shares
(as upstream Valkey builds it); it is not installed. A C or C++ program that
embeds libvalkey builds the submodule on its own, which gives the complete
library with its own sds, its CMake package and pkg-config file:

    % cmake -S third_party/libvalkey -B build-libvalkey -DDISABLE_TESTS=ON [-DBUILD_SHARED_LIBS=OFF]
    % cmake --build build-libvalkey && cmake --install build-libvalkey --prefix <dir>

`cmake --install` also installs the service's configuration into
`/etc/valkey-streams` and its systemd units into `/lib/systemd/system`
(absolute paths, so run it as root or with `DESTDIR`), but it does not create
the service user, the password or enable the units: for a production host,
install the Debian package described next, which does.

## Deploying the mailbox server as a systemd service

The server is deployed as the Debian package `valkey-streams`, which CPack
builds from a static build on any host (no dpkg needed there):

    % cmake --preset static && cmake --build --preset static && cpack --preset static
    % scp build-static/valkey-streams_*_amd64.deb host:
    % ssh host 'sudo dpkg -i valkey-streams_*_amd64.deb'

The package installs the programs (`valkey-server` with its `valkey-check-aof`
/ `valkey-check-rdb` links, `valkey-cli`, `valkey-router` and the units' helper
`valkey-streams-ctl`) under `/opt/valkey-streams/bin`, the configuration
`/etc/valkey-streams/valkey-streams.conf` (a conffile: local changes survive
upgrades) and the systemd units `valkey-streams.service`,
`valkey-streams-aofrw.service` and `valkey-streams-aofrw.timer`. Its maintainer
scripts (`server/deploy/debian/`) create the `valkey-streams` system user,
generate the passwords of the ACL users `default` (`admin.pass`), `vs-claim`
(`claim.pass`) and `vs-waker-<hostname>` (`waker.pass`) once into
`/etc/valkey-streams` (kept across upgrades; an `auth.conf` of an older
package gives its `requirepass` to `default`; read them with `sudo cat`),
write `/etc/valkey-streams/users.acl` (the server's `aclfile`; ACL state is
not in the AOF) from them at every configure, enable the service and the timer and
(re)start them; on a host without a running systemd (a container) the units
are only enabled. `dpkg -r` stops and removes the service; `dpkg --purge` also
removes the configuration, the passwords and the user, but keeps the data in
`/var/lib/valkey-streams`.

The server runs next to anything else on the host, with its own user, paths,
port and socket: it keeps its data in `/var/lib/valkey-streams` and listens on
`127.0.0.1:6390` and `/run/valkey-streams/valkey.sock`, with `appendonly yes`,
`appendfsync always` and `maxmemory-policy noeviction`. If another process
already holds the port, the package's configuration step fails without
starting anything; free the port or change it in `valkey-streams.conf`, then
`sudo dpkg --configure -a`.

The unit caps the memory of the server and its AOF-rewrite child together
(`MemoryMax=640M`, `OOMPolicy=stop`, then `Restart=on-failure`), and
`systemctl start` returns only once the server answers PING and has loaded its
AOF (`valkey-streams-ctl ready` as `ExecStartPost`; the static build has no
libsystemd for `Type=notify`). Automatic AOF rewrite is off; the AOF is
rewritten daily by `valkey-streams-aofrw.timer`, or by hand with
`systemctl start valkey-streams-aofrw.service`.

# Code contributions

Please see the [CONTRIBUTING.md][2]. For security bugs and vulnerabilities, please see [SECURITY.md][3].

# Valkey is an open community project under LF Projects

Valkey a Series of LF Projects, LLC
2810 N Church St, PMB 57274
Wilmington, Delaware 19802-4447

[1]: https://github.com/valkey-io/valkey/blob/unstable/COPYING
[2]: https://github.com/valkey-io/valkey/blob/unstable/CONTRIBUTING.md
[3]: https://github.com/valkey-io/valkey/blob/unstable/SECURITY.md
