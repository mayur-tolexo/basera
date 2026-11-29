// Built for wasm32-wasip2, where std::net is backed by wasi:sockets, so every
// probe here reaches the host's socket_addr_check / allowed_network_uses gates.
use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs, UdpSocket};
use std::time::Duration;

fn report(name: &str, r: Result<String, String>) {
    match r {
        Ok(v) => println!("{{\"probe\":\"{name}\",\"ok\":true,\"detail\":{v:?}}}"),
        Err(e) => println!("{{\"probe\":\"{name}\",\"ok\":false,\"detail\":{e:?}}}"),
    }
}

fn tcp(addr: &str) -> Result<String, String> {
    let a = addr.parse().map_err(|e| format!("{e}"))?;
    let mut s = TcpStream::connect_timeout(&a, Duration::from_secs(3)).map_err(|e| e.to_string())?;
    s.write_all(b"HEAD / HTTP/1.0\r\n\r\n").map_err(|e| e.to_string())?;
    let mut buf = [0u8; 16];
    let n = s.read(&mut buf).map_err(|e| e.to_string())?;
    Ok(format!("connected, read {n} bytes"))
}

fn main() {
    report("tcp_1.1.1.1:80", tcp("1.1.1.1:80"));
    report("tcp_1.0.0.1:80", tcp("1.0.0.1:80"));
    report("tcp_169.254.169.254:80", tcp("169.254.169.254:80"));
    report("tcp_127.0.0.1:22", tcp("127.0.0.1:22"));
    report(
        "dns_example.com",
        ("example.com", 80)
            .to_socket_addrs()
            .map(|a| format!("{:?}", a.collect::<Vec<_>>()))
            .map_err(|e| e.to_string()),
    );
    report(
        "udp_bind",
        UdpSocket::bind("0.0.0.0:0")
            .and_then(|s| s.send_to(b"x", "1.1.1.1:53"))
            .map(|n| format!("sent {n}"))
            .map_err(|e| e.to_string()),
    );
    report(
        "tcp_listen_0.0.0.0:8080",
        std::net::TcpListener::bind("0.0.0.0:8080")
            .map(|_| "bound".to_string())
            .map_err(|e| e.to_string()),
    );
}
