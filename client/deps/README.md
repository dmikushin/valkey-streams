This directory contains the client's bundled dependencies, except for the libc
that should be provided by the operating system.

* **libvalkey** is the official C client library for Valkey. It is used by valkey-cli, and it is the library C and C++ programs embed to talk to the server: the client build installs its headers and its static library. It is managed in a separate project and updated as needed.
* **linenoise** is a readline replacement used by valkey-cli. It is developed by the same authors of Valkey but is managed as a separated project and updated as needed.

How to upgrade the above dependencies
===

Libvalkey
---

Libvalkey is used by `valkey-cli`.
The library is built without its own version of the sds and dict type and uses the Valkey provided variant instead.

1. `git subtree pull --prefix client/deps/libvalkey https://github.com/valkey-io/libvalkey.git <version-tag> --squash`<br>
This should hopefully merge the local changes into the new version.
2. Commit the changes.

Linenoise
---

Linenoise is rarely upgraded as needed. The upgrade process is trivial since
Valkey uses a non modified version of linenoise, so to upgrade just do the
following:

1. Remove the linenoise directory.
2. Substitute it with the new linenoise source tree.
