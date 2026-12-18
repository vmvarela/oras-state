# Local storage comparison

This standalone Go module compares the checked-out oras-state client against
the Git storage adapter from terraform-backend-git v0.1.12. Its dependencies
are isolated from the library. Run from this directory on Linux with Git
(including git-http-backend), Go 1.26.9 or later and Zot on PATH. The initial
run used the Zot v2.1.0 minimal binary named zot.

```sh
go test -run '^$' -bench '^BenchmarkStorage$' -benchtime=3x -count=3 -timeout=10m
```

For more samples of one operation, use e.g.

```sh
go test -run '^$' -bench '^BenchmarkStorage$/^102400$/^cycle$' -benchtime=10x -count=5
```

The cycle includes four variants. `git` uses the Git storage adapter,
`oci` calls VerifyLock then Put, and `oci-locked` calls PutLocked with the
acquired lock ID. The `oci-update` case uses the coordinated Update callback.
Both locked write paths verify ownership again after staging. All variants
compare the input bytes and change only the serial.
The requests/op metric counts HTTP requests during the timed loop.
Use the same delay for both adapters to explore latency sensitivity.

```sh
go test -run '^$' -bench '^BenchmarkStorage$/^102400$/^cycle$' -benchtime=5x -count=3 -request-delay=10ms
```

Each sub-benchmark starts a temporary loopback service and seeds one state
before timing. The Git fixture uses Smart HTTP via Git's CGI backend and a
temporary bare repository. The OCI fixture uses a persistent Zot process.
The CGI process startup cost is included in Git requests. Both clients call
the storage APIs directly, excluding Terraform and any frontend HTTP server.
Git uses its in-memory shallow clone. The OCI client uses the hashed layout,
no compression, no optional version tags and the default 100 ms lock
stability window. Git commits retain history.

| Operation | Measured work |
| --- | --- |
| cold | New storage client, read, compare bytes and close. Servers and OS caches are already warm. |
| warm | Reused client, read and compare bytes. |
| write | Increment the serial and publish without taking a lock. |
| lock | Acquire and release an uncontended lock. |
| cycle | Acquire, read, compare bytes, verify ownership, increment the serial, publish and unlock. |

The deterministic JSON payloads are 10 KiB, 100 KiB, 1 MiB and 10 MiB.
Only the serial changes. Both adapters read back and validate the final
state outside the timed loop. The cycle tests equivalent steps, not equivalent
concurrency guarantees. Use fixed iteration counts so both stores receive
the same number of updates. Compare medians of repeated ns/op measurements.
A run reports means per batch, not per-request percentiles.

Results depend on Git server implementation, disk, CPU and network. These
fixtures do not model GitHub, GHCR, concurrent writers or long histories.
