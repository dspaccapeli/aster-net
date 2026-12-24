package main

import (
	"fmt"
	"io"
	"net"
)

// 500 TCP connections over loopback at once, each 200 echo round trips of 64 bytes: goroutines on net.
func main() {
	conns := 500
	rounds := 200
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		panic(err)
	}
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go func() {
				buf := make([]byte, 4096)
				for {
					n, err := c.Read(buf)
					if n > 0 {
						c.Write(buf[:n])
					}
					if err != nil {
						c.Close()
						return
					}
				}
			}()
		}
	}()
	port := l.Addr().(*net.TCPAddr).Port
	msg := []byte("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef")
	oks := make(chan int, conns)
	for i := 0; i < conns; i++ {
		go func() {
			c, err := net.Dial("tcp", fmt.Sprintf("127.0.0.1:%d", port))
			if err != nil {
				fmt.Println(err)
				oks <- 0
				return
			}
			ok := 0
			back := make([]byte, len(msg))
			for r := 0; r < rounds; r++ {
				c.Write(msg)
				if _, err := io.ReadFull(c, back); err == nil && string(back) == string(msg) {
					ok++
				}
			}
			c.Close()
			oks <- ok
		}()
	}
	total := 0
	for i := 0; i < conns; i++ {
		total += <-oks
	}
	fmt.Println(total)
}
