#![cfg(feature = "proxy")]

use std::net::SocketAddr;
use std::time::Duration;

use tokio::net::UdpSocket;
use tokio::time::{sleep, timeout};

use realm_core::udp::run_udp;
use realm_core::endpoint::{Endpoint, RemoteAddr, ConnectOpts, ProxyOpts};

const ROUNDS: usize = 20;
const SIGNATURE: &[u8] = b"\r\n\r\n\0\r\nQUIT\n";

fn expected_header(src: SocketAddr, dst: SocketAddr) -> Vec<u8> {
    let mut header = SIGNATURE.to_vec();
    match (src, dst) {
        (SocketAddr::V4(src), SocketAddr::V4(dst)) => {
            header.extend([0x21, 0x12, 0x00, 12]);
            header.extend(src.ip().octets());
            header.extend(dst.ip().octets());
        }
        (SocketAddr::V6(src), SocketAddr::V6(dst)) => {
            header.extend([0x21, 0x22, 0x00, 36]);
            header.extend(src.ip().octets());
            header.extend(dst.ip().octets());
        }
        _ => panic!("address family mismatch"),
    }
    header.extend(src.port().to_be_bytes());
    header.extend(dst.port().to_be_bytes());
    header
}

async fn relay(listen: &str, remote: &str, send_proxy_udp: bool) {
    let listen: SocketAddr = listen.parse().unwrap();
    let remote: SocketAddr = remote.parse().unwrap();

    let server = UdpSocket::bind(remote).await.unwrap();

    tokio::spawn(run_udp(Endpoint {
        laddr: listen,
        raddr: RemoteAddr::SocketAddr(remote),
        conn_opts: ConnectOpts {
            associate_timeout: 5,
            proxy_opts: ProxyOpts {
                send_proxy_udp,
                ..Default::default()
            },
            ..Default::default()
        },
        bind_opts: Default::default(),
        extra_raddrs: Vec::new(),
    }));
    sleep(Duration::from_millis(500)).await;

    let any = SocketAddr::new(listen.ip(), 0);
    let clients = [UdpSocket::bind(any).await.unwrap(), UdpSocket::bind(any).await.unwrap()];

    let mut buf = vec![0; 2048];

    // queue several datagrams from interleaved clients before reading any of them
    for i in 0..ROUNDS {
        for (id, client) in clients.iter().enumerate() {
            client.send_to(format!("{id}:{i}").as_bytes(), listen).await.unwrap();
        }
    }

    // order is not checked here, only that each datagram arrives intact, exactly once
    let mut seen = [[false; ROUNDS]; 2];
    for _ in 0..ROUNDS * clients.len() {
        let (n, peer) = timeout(Duration::from_secs(2), server.recv_from(&mut buf))
            .await
            .unwrap()
            .unwrap();
        // payload is "{client id}:{sequence}" and starts after the header, if any
        let offset = match (send_proxy_udp, listen) {
            (false, _) => 0,
            (true, SocketAddr::V4(_)) => 28,
            (true, SocketAddr::V6(_)) => 52,
        };
        let payload = std::str::from_utf8(&buf[offset..n]).unwrap();
        let (id, seq) = payload.split_once(':').unwrap();
        let (id, seq): (usize, usize) = (id.parse().unwrap(), seq.parse().unwrap());
        assert!(!std::mem::replace(&mut seen[id][seq], true), "duplicate {payload}");

        let expected = if send_proxy_udp {
            expected_header(clients[id].local_addr().unwrap(), listen)
        } else {
            Vec::new()
        };
        assert_eq!(&buf[..offset], &expected[..]);

        // replies carry no header, and must reach the client unchanged
        server.send_to(b"Pong", peer).await.unwrap();
    }

    for client in clients.iter() {
        for _ in 0..ROUNDS {
            let (n, peer) = timeout(Duration::from_secs(2), client.recv_from(&mut buf))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(peer, listen);
            assert_eq!(&buf[..n], b"Pong");
        }
    }
}

#[tokio::test]
async fn udp_proxy_ipv4() {
    relay("127.0.0.1:10100", "127.0.0.1:20100", true).await;
}

#[tokio::test]
async fn udp_proxy_ipv6() {
    relay("[::1]:10101", "[::1]:20101", true).await;
}

#[tokio::test]
async fn udp_proxy_disabled() {
    relay("127.0.0.1:10102", "127.0.0.1:20102", false).await;
}
