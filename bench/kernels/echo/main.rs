// 500 TCP connections over loopback at once, each 200 echo round trips of 64 bytes. Rust's std has no tasks, so every
// connection end is an OS thread.
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::mpsc::channel;
use std::thread;

fn main() {
    let conns = 500;
    let rounds = 200;
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    thread::spawn(move || {
        for _ in 0..conns {
            let (mut c, _) = listener.accept().unwrap();
            c.set_nodelay(true).unwrap();
            thread::spawn(move || {
                let mut buf = [0u8; 4096];
                loop {
                    match c.read(&mut buf) {
                        Ok(0) | Err(_) => return,
                        Ok(n) => {
                            if c.write_all(&buf[..n]).is_err() {
                                return;
                            }
                        }
                    }
                }
            });
        }
    });
    let msg = b"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    let (tx, rx) = channel();
    for _ in 0..conns {
        let tx = tx.clone();
        thread::spawn(move || {
            let mut c = TcpStream::connect(("127.0.0.1", port)).unwrap();
            c.set_nodelay(true).unwrap();
            let mut ok = 0;
            let mut back = [0u8; 64];
            for _ in 0..rounds {
                c.write_all(msg).unwrap();
                if c.read_exact(&mut back).is_ok() && &back == msg {
                    ok += 1;
                }
            }
            tx.send(ok).unwrap();
        });
    }
    drop(tx);
    let total: i64 = rx.iter().sum();
    println!("{}", total);
}
