# `@aster/net`

Non-blocking TCP networking for [Aster](https://github.com/dspaccapeli/aster). Inside an `@aster/task` task, socket waits park the task on `kqueue`/`epoll` instead of blocking its worker thread; on OS threads (`std/thread`), calls wait normally.

## Usage

Add `@aster/net` to your `aster.pkg` (companion `net.c` requires `allow_unsafe`):

```toml
name = "my-app"
allow_unsafe = ["@aster/net"]

[deps]
"@aster/net" = { git = "https://github.com/dspaccapeli/aster-net.git", tag = "v0.0.1" }
```

Fetch and lock:

```sh
aster fetch
```

Then import it in Aster:

```rust
import "@aster/net"
import "std/io"

fn main() -> i32 {
    let listener = net.listen("127.0.0.1", 8080).unwrap()
    io.println(listener.port())
    return 0
}
```

## Testing

```sh
aster test
aster test --sanitizer=address
```

## License

Dual-licensed under Apache-2.0 ([LICENSE-APACHE](LICENSE-APACHE)) or MIT ([LICENSE-MIT](LICENSE-MIT)).
