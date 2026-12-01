use std::net::SocketAddr;
use std::time::Duration;

use tokio::net::UdpSocket;
use tokio::time::{sleep, timeout};

use realm_core::udp::run_udp;
use realm_core::endpoint::{Endpoint, RemoteAddr, ConnectOpts};

// echo every packet back, after a delay, so that the relay has to wait for it
async fn echo(socket: UdpSocket) {
    let mut buf = vec![0; 1500];
    loop {
        let (n, peer) = socket.recv_from(&mut buf).await.unwrap();
        sleep(Duration::from_millis(5)).await;
        socket.send_to(&buf[..n], peer).await.unwrap();
    }
}

async fn start_relay(conn_opts: ConnectOpts) -> SocketAddr {
    let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let raddr = server.local_addr().unwrap();
    tokio::spawn(echo(server));

    // pick a free port for the relay
    let laddr = UdpSocket::bind("127.0.0.1:0").await.unwrap().local_addr().unwrap();
    tokio::spawn(run_udp(Endpoint {
        laddr,
        raddr: RemoteAddr::SocketAddr(raddr),
        conn_opts,
        bind_opts: Default::default(),
        extra_raddrs: Vec::new(),
    }));
    sleep(Duration::from_millis(100)).await;
    laddr
}

async fn client(relay: SocketAddr) -> UdpSocket {
    let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    socket.connect(relay).await.unwrap();
    socket
}

async fn ping(socket: &UdpSocket, msg: &[u8]) -> Option<Vec<u8>> {
    socket.send(msg).await.unwrap();
    let mut buf = vec![0; 1500];
    let n = timeout(Duration::from_millis(500), socket.recv(&mut buf)).await.ok()?;
    buf.truncate(n.unwrap());
    Some(buf)
}

#[tokio::test]
async fn sessions_share_buffers() {
    let relay = start_relay(ConnectOpts {
        associate_timeout: 5,
        ..Default::default()
    })
    .await;

    let mut clients = Vec::new();
    for _ in 0..32 {
        clients.push(client(relay).await);
    }

    // replies are in flight for all sessions at once, each must get its own
    for round in 0..4 {
        let msgs: Vec<Vec<u8>> = (0..clients.len())
            .map(|i| vec![(i * 4 + round) as u8; 1 + i * 40 + round])
            .collect();
        for (socket, msg) in clients.iter().zip(&msgs) {
            socket.send(msg).await.unwrap();
        }
        for (socket, msg) in clients.iter().zip(&msgs) {
            let mut buf = vec![0; 1500];
            let n = timeout(Duration::from_secs(2), socket.recv(&mut buf))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(&buf[..n], &msg[..]);
        }
    }
}

#[tokio::test]
async fn session_limit() {
    let relay = start_relay(ConnectOpts {
        associate_timeout: 2,
        max_associations: 2,
        ..Default::default()
    })
    .await;

    let a = client(relay).await;
    let b = client(relay).await;
    let c = client(relay).await;

    assert_eq!(ping(&a, b"a").await.as_deref(), Some(&b"a"[..]));
    assert_eq!(ping(&b, b"b").await.as_deref(), Some(&b"b"[..]));

    // full: new clients are dropped, existing ones still work
    assert_eq!(ping(&c, b"c").await, None);
    assert_eq!(ping(&a, b"a").await.as_deref(), Some(&b"a"[..]));
    assert_eq!(ping(&b, b"b").await.as_deref(), Some(&b"b"[..]));

    // slots are freed on expiry
    sleep(Duration::from_millis(2500)).await;
    assert_eq!(ping(&c, b"c").await.as_deref(), Some(&b"c"[..]));
}
