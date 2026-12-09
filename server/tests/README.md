Valkey Test Suite
=================

Overview
--------

Integration tests are written in Tcl, a high-level, general-purpose, interpreted, dynamic programming language [[source](https://wiki.tcl-lang.org/page/What+is+Tcl)].
`runtest` is the main entrance point for running integration tests.
For example, to run a single test;

```shell
./runtest --single unit/your_test_name
# For additional arguments, you may refer to the `runtest` script itself.
```

`runtest` is run from the `server/` directory and tests the binaries in
`../build/bin`, the output directory of `cmake -B build && cmake --build build`
run in the repository root. To test the binaries of another build directory,
set `VALKEY_BIN_DIR` (absolute, or relative to `server/`):

```shell
VALKEY_BIN_DIR=../build-tls/bin ./runtest --tls
```

Some tests run `valkey-cli`, so the directory must hold both `valkey-server` and
`valkey-cli`: build the server and the client.

The normal execution mode of the test suite involves starting and manipulating
local `valkey-server` instances, inspecting process state, log files, etc.

The test suite also supports execution against an external server, which is
enabled using the `--host` and `--port` parameters. When executing against an
external server, tests tagged `external:skip` are skipped.

There are additional runtime options that can further adjust the test suite to
match different external server configurations. All options are listed by
`./runtest --help`. The following table is just a subset of the options:

| Option                     | Impact                                                   |
| -------------------------- | -------------------------------------------------------- |
| `--singledb`               | Only use database 0, don't assume others are supported. |
| `--ignore-digest`          | Skip key value digest validations. |
| `--large-memory`           | Enables tests that consume more than 100MB |
| `--tls`                    | Run tests with TLS. See below. |
| `--other-server-path PATH` | Run compatibility tests with another server executable. |
| `--help`                   | Displays the full set of options. |

Running with TLS requires the following preparations:

* Build Valkey with TLS support, e.g. using `cmake -B build -DBUILD_TLS=yes && cmake --build build -j`.
* Run `./utils/gen-test-certs.sh` to generate a root CA and a server certificate.
* Install TLS support for TCL, e.g. the `tcl-tls` package on Debian/Ubuntu.

Debugging
---------

You can set a breakpoint and invoke a minimal debugger using the `bp` function.

```
... your test code before break-point
bp 1
... your test code after break-point
```

The `bp 1` will give back the tcl interpreter to the developer, and allow you to interactively print local variables (through `puts`), run functions and so forth [[source](https://wiki.tcl-lang.org/page/A+minimal+debugger)]. 
`bp` takes a single argument, which is `1` for the case above, and is used to label a breakpoint with a string.
Labels are printed out when breakpoints are hit, so you can identify which breakpoint was triggered.
Breakpoints can be skipped by setting the global variable `::bp_skip`, and by providing the labels you want to skip.

The minimal debugger comes with the following predefined functions.
* Press `c` to continue past the breakpoint.
* Press `i` to print local variables.

Tags
----

Tags are applied to tests to classify them according to the subsystem they test,
but also to indicate compatibility with different run modes and required
capabilities.

Tags can be applied in different context levels:
* `start_server` context
* `tags` context that bundles several tests together
* A single test context.

Some tags are restricted to top-level use only. These tags are `large-memory`, `needs:other-server`, `compatible-redis` and `network`.

The following compatibility and capability tags are currently used:

| Tag                       | Indicates |
| ------------------------- | --------- |
| `external:skip`           | Not compatible with external servers, e.g. needs to start the server with its own configuration or to read its AOF files from the test host. |
| `large-memory`            | Test that requires more than 100MB |
| `tls`                     | Uses TLS. |
| `tls:skip`                | Not compatible with `--tls`. |
| `ipv6`                    | Uses IPv6. |
| `needs:debug`             | Uses the `DEBUG` command or other debugging focused commands (like `OBJECT REFCOUNT`). |
| `needs:pfdebug`           | Uses the `PFDEBUG` command. |
| `needs:config-maxmemory`  | Uses `CONFIG SET` to manipulate memory limit, eviction policies, etc. |
| `needs:config-resetstat`  | Uses `CONFIG RESETSTAT` to reset statistics. |
| `needs:reset`             | Uses `RESET` to reset client connections. |
| `needs:save`              | Uses `SAVE` or `BGSAVE` to create an RDB file. |
| `needs:other-server`      | Requires `--other-server-path`. |
| `compatible-redis`        | Tests that run against Redis (compatibility tests). |
| `network`                 | Tests that require network operations. |
| `singledb`                | Test runs as if `--singledb` was given. |
| `valgrind:skip`           | Not compatible with `--valgrind`. |

When using an external server (`--host` and `--port`), filtering using the
`external:skip` tags is done automatically.

When using `--valgrind`, filtering using the `valgrind:skip` tag is done
automatically.

When not using `--large-memory`, filtering using the `largemem:skip` tag is done
automatically.

In addition, it is possible to specify additional configuration. For example, to
run tests on a server that does not permit `SAVE` or `BGSAVE` use:

    ./runtest --host <host> --port <port> --tags -needs:save

