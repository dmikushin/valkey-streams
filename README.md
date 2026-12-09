[![codecov](https://codecov.io/gh/valkey-io/valkey/graph/badge.svg?token=KYYSJAYC5F)](https://codecov.io/gh/valkey-io/valkey)
[![OpenSSF Scorecard](https://api.securityscorecards.dev/projects/github.com/valkey-io/valkey/badge)](https://securityscorecards.dev/viewer/?uri=github.com/valkey-io/valkey)

This project was forked from the open source Redis project right before the transition to their new source available licenses.

This README is just a fast *quick start* document. More details can be found under [valkey.io](https://valkey.io/)

# What is Valkey?

Valkey is a high-performance data structure server that primarily serves key/value workloads.
It supports a wide range of native structures and an extensible plugin system for adding new data structures and access patterns.

# Building Valkey

Valkey is built with CMake (3.24 or newer) and a C11 compiler. It is
developed and tested on Linux.

    % cmake -B build
    % cmake --build build -j

The binaries are placed in `build/bin`: `valkey-server`, `valkey-cli`, and the
`valkey-check-aof` / `valkey-check-rdb` links to `valkey-server`. The default
build type is `Release` (`-O3` with link time optimization, assertions, frame
pointers and debug info kept); pass `-DCMAKE_BUILD_TYPE=Debug` for an
unoptimized build.

Build options, passed as `-D<option>=<value>` when configuring:

- `BUILD_TLS=yes|no` enable TLS support; needs the OpenSSL development
  libraries (e.g. libssl-dev on Debian/Ubuntu). Default: `no`
- `BUILD_MALLOC=jemalloc|libc|tcmalloc|tcmalloc_minimal` choose the allocator.
  Default: `jemalloc`, which has proven to fragment less than libc malloc
- `BUILD_SANITIZER=address|thread|undefined` build with a sanitizer
- `BUILD_UNIT_GTESTS=yes|no` also build the `valkey-unit-gtests` executable;
  needs GoogleTest and GoogleMock installed. Default: `no`
- `USE_SYSTEMD=yes|no` systemd supervision support. Default: used when
  libsystemd is found
- `USE_LIBBACKTRACE=yes|no` enhanced stack traces with file names and line
  numbers for all functions (including static ones). Default: `no`
- `CMAKE_INSTALL_PREFIX=/installation/path` install prefix. Default: `/usr/local`

CMake caches the options of a build directory in its `CMakeCache.txt`. To
change them, either reconfigure with new `-D` values or delete the build
directory and configure again. Each build configuration can live in its own
directory, e.g. `cmake -B build-tls -DBUILD_TLS=yes`.

To see the full compiler command lines, use:

    % cmake --build build -j --verbose

During configuration CMake writes `build/compile_commands.json`, which many
editors use for code completion (via `clangd`).

## Testing

After building Valkey, it is a good idea to test it. From the repository root:

    % ./runtest

The tests use the binaries in `build/bin`; to test another build directory, set
`VALKEY_BIN_DIR`, e.g. `VALKEY_BIN_DIR=build-tls/bin ./runtest --tls`. Unit tests
need a build configured with `-DBUILD_UNIT_GTESTS=yes`:

    % cmake --build build -j --target test-unit

More about running the integration tests can be found in
[tests/README.md](tests/README.md) and for unit tests, see
[src/unit/README.md](src/unit/README.md).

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

If you want to provide your valkey.conf, you have to run it using an additional
parameter (the path of the configuration file):

    % ./build/bin/valkey-server /path/to/valkey.conf

It is possible to alter the Valkey configuration by passing parameters directly
as options using the command line. Examples:

    % ./build/bin/valkey-server --port 9999 --appendonly yes
    % ./build/bin/valkey-server /etc/valkey/6379.conf --loglevel debug

All the options in valkey.conf are also supported as options using the command
line, with exactly the same name.

# Running Valkey with TLS:

## Running manually

To manually run a Valkey server with TLS mode (assuming `./utils/gen-test-certs.sh`
was invoked so sample certificates/keys are available):

* TLS built-in mode:
    ```
    ./build/bin/valkey-server --tls-port 6379 --port 0 \
        --tls-cert-file ./tests/tls/valkey.crt \
        --tls-key-file ./tests/tls/valkey.key \
        --tls-ca-cert-file ./tests/tls/ca.crt
    ```

Note that you can disable TCP by specifying `--port 0` explicitly.
It's also possible to have both TCP and TLS available at the same time,
but you'll have to assign different ports.

Use `valkey-cli` to connect to the Valkey server:
```
./build/bin/valkey-cli --tls \
    --cert ./tests/tls/valkey.crt \
    --key ./tests/tls/valkey.key \
    --cacert ./tests/tls/ca.crt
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

In order to install Valkey binaries into /usr/local/bin, just use:

    % cmake --install build

Use `cmake --install build --prefix /some/other/directory` if you wish to use a
different destination.

`cmake --install` will just install binaries in your system, but will not configure
init scripts and configuration files in the appropriate place. This is not
needed if you just want to play a bit with Valkey, but if you are installing
it the proper way for a production system, we have a script that does this
for Ubuntu and Debian systems:

    % cd utils
    % ./install_server.sh

_Note_: `install_server.sh` will not work on macOS; it is built for Linux only.

The script will ask you a few questions and will setup everything you need
to run Valkey properly as a background daemon that will start again on
system reboots.

You'll be able to stop and start Valkey using the script named
`/etc/init.d/valkey_<portnumber>`, for instance `/etc/init.d/valkey_6379`.

# Code contributions

Please see the [CONTRIBUTING.md][2]. For security bugs and vulnerabilities, please see [SECURITY.md][3].

# Valkey is an open community project under LF Projects

Valkey a Series of LF Projects, LLC
2810 N Church St, PMB 57274
Wilmington, Delaware 19802-4447

[1]: https://github.com/valkey-io/valkey/blob/unstable/COPYING
[2]: https://github.com/valkey-io/valkey/blob/unstable/CONTRIBUTING.md
[3]: https://github.com/valkey-io/valkey/blob/unstable/SECURITY.md
