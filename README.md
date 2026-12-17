# go-oci8

[![GoDoc Reference](https://godoc.org/github.com/mattn/go-oci8?status.svg)](http://godoc.org/github.com/mattn/go-oci8)
[![Build Status](https://github.com/mattn/go-oci8/actions/workflows/test.yml/badge.svg?branch=master)](https://github.com/mattn/go-oci8/actions/workflows/test.yml)
[![Go Report Card](https://goreportcard.com/badge/github.com/mattn/go-oci8)](https://goreportcard.com/report/github.com/mattn/go-oci8)


## Description

Golang Oracle database driver conforming to the Go database/sql interface

## Installation

Install Oracle Instant Client (Basic or Basic Light is enough; the SDK is not needed) or a full Oracle client:

https://www.oracle.com/database/technologies/instant-client/downloads.html

Then:

```
go get github.com/mattn/go-oci8
```

go-oci8 does not use cgo. The OCI library is loaded at run time with
[purego](https://github.com/ebitengine/purego), so no C compiler, SDK headers
or pkg-config are needed, and it builds with `CGO_ENABLED=0` and cross compiles.
Go 1.25 or later is required.

The OCI library (`libclntsh.so` on Linux, `libclntsh.dylib` on macOS, `oci.dll`
on Windows) is loaded on the first connection:

- If the environment variable `GO_OCI8_LIBRARY` is set, only that path is tried, e.g.
  `GO_OCI8_LIBRARY=/opt/oracle/instantclient_23_26/libclntsh.so`.
- Otherwise `$ORACLE_HOME/lib` (`$ORACLE_HOME` and `$ORACLE_HOME/bin` on Windows) is
  tried first, then the system library search path: `LD_LIBRARY_PATH` or
  `ldconfig` on Linux, `DYLD_LIBRARY_PATH` on macOS, the DLL search path
  (including `PATH`) on Windows.

If the library cannot be loaded, `sql.Open` still succeeds but the first
connection (e.g. `db.Ping()`) returns an error saying so.

`CGO_ENABLED=0` builds are supported on linux/amd64, linux/arm64, darwin/amd64,
darwin/arm64 and windows. On other platforms build with `CGO_ENABLED=1`
(still no Oracle SDK needed).

### Upgrading from the cgo version

Earlier versions were built with cgo. If you upgrade:

- `oci8.pc`, `PKG_CONFIG_PATH`, the `noPkgConfig` build tag and `CGO_CFLAGS`/`CGO_LDFLAGS` are no longer used and can be removed.
- The Instant Client SDK package is no longer needed; Basic or Basic Light is enough.
- The library must be findable at run time as described above (this was already needed before for the dynamic linker).

Try the simple select example:

https://godoc.org/github.com/mattn/go-oci8#example-package--SqlSelect

## SQL Examples

SQL examples can be found in the GoDoc reference:

https://godoc.org/github.com/mattn/go-oci8

And in _example:

https://github.com/mattn/go-oci8/tree/master/_example

## Author

Yasuhiro Matsumoto (a.k.a mattn)

## Special Thanks

Jamil Djadala
