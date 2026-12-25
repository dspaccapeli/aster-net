<p align="center">
  <img src="docs/aster-net-mascot.png" alt="@aster/net mascot" width="160" />
</p>

<h1 align="center">@aster/net</h1>

<p align="center">
  <strong>Non-blocking TCP networking for <a href="https://github.com/dspaccapeli/aster">Aster</a> — backed by <code>kqueue</code>/<code>epoll</code> and the runtime Parker hook.</strong>
</p>

---

## Why `@aster/net`?

- **Works with both OS threads and `@aster/task`.** On OS threads (`std/thread`), socket calls wait normally. Inside an `@aster/task` task, any call that would block parks the task on `kqueue` (macOS/BSD) or `epoll` (Linux) so thousands of concurrent connections share a handful of worker threads—with zero dependency on `@aster/task` itself.
- **Clean timeouts & half-close.** First-class `accept_timeout`, `connect_timeout`, `read_timeout`, `write_timeout`, and `shutdown_read` / `shutdown_write` / `shutdown`.
- **Zero-copy streaming.** `Conn` implements `std/io.Reader` and `std/io.Writer`, plugging straight into `io.write_all` and `io.copy`.
- **Deterministic socket lifetime.** Dropping a `Listener` or `Conn` closes its descriptor immediately.

## Install

Add `@aster/net` to your `aster.pkg` (companion `net.c` requires `allow_unsafe`):

```toml
name = "my-app"
allow_unsafe = ["@aster/net"]

[deps]
"@aster/net" = { git = "https://github.com/dspaccapeli/aster-net.git", tag = "v0.0.3" }
```

This version needs Aster v0.0.9 or later.

Fetch and pin its SHA-256 in `aster.lock`:

```sh
aster fetch
```

## A taste

```rust
import "@aster/net"
import "std/io"
import "std/thread"

fn main() -> i32 {
    let listener = net.listen("127.0.0.1", 0).unwrap()
    let port = listener.port()

    let server = thread.spawn([sink listener] || {
        var conn = listener.accept().unwrap()
        let msg = conn.read(64).unwrap()
        let _ = conn.write(msg).unwrap()
        return 0
    })

    var client = net.connect("127.0.0.1", port).unwrap()
    let _ = client.write("hello aster").unwrap()
    io.println(client.read(64).unwrap())
    let _ = server.join()
    return 0
}
```

See [examples/tasks_net/](examples/tasks_net) for a concurrent server combining `@aster/net` with [`@aster/task`](https://github.com/dspaccapeli/aster-task).

## API

| Item | Description |
| :--- | :--- |
| `listen(host: str, port: u16) -> Result<Listener, Error>` | Binds a TCP listener (`port = 0` picks an ephemeral port; `host = ""` binds all interfaces) |
| `Listener.accept(self)`, `accept_timeout(self, ms)` | Accepts the next connection, optionally with a millisecond timeout |
| `Listener.port(self) -> u16` | Returns the bound port |
| `connect(host: str, port: u16)`, `connect_timeout(host, port, ms)` | Connects to `host:port`, trying each resolved address |
| `Conn.read(inout self, max)`, `read_timeout(inout self, max, ms)` | Reads up to `max` raw bytes (`""` on EOF) |
| `Conn.write(inout self, data)`, `write_timeout(inout self, data, ms)` | Writes all bytes of `data` |
| `Conn.shutdown_read()`, `shutdown_write()`, `shutdown()` | Half-close or full TCP shutdown |
| `io.Reader` / `io.Writer` on `Conn` | Zero-copy `Slice<u8>` streaming (`read_buf`, `write_buf`) |
| `Error` | `.op()`, `.code()`, `.is_timeout()`, implements `core.Display` |

## Testing

```sh
# Standalone tests (std/thread)
aster test
aster test --sanitizer=address

# Integration tests with @aster/task (kqueue/epoll task parking)
aster fetch tests/with_task
aster test tests/with_task
aster test tests/with_task --sanitizer=address
```

## Benchmark

`echo` opens 500 TCP connections over loopback at once, with 200 echo round trips each. The versions in Aster, Go and Rust
all print `100000`:

```sh
aster fetch bench
aster build --release bench/kernels/echo -o /tmp/echo-aster && time /tmp/echo-aster
go build -o /tmp/echo-go bench/kernels/echo/main.go && time /tmp/echo-go
rustc -O bench/kernels/echo/main.rs -o /tmp/echo-rs && time /tmp/echo-rs
```

## License

Dual-licensed under either of Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE)) or MIT License ([LICENSE-MIT](LICENSE-MIT)), at your option.
