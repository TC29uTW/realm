use std::io::Result;
use std::net::SocketAddr;
use std::sync::Arc;
use std::task::{Context, Poll};
use tokio::net::UdpSocket;

use super::SockMap;
use super::{socket, batched};
use super::header::Header;

use crate::trick::Ref;
use crate::time::timeoutfut;
use crate::dns::resolve_addr;
use crate::endpoint::{RemoteAddr, ConnectOpts};

use batched::{Packet, SockAddrStore};
use registry::Registry;
mod registry {
    use super::*;
    type Range = std::ops::Range<u16>;

    pub struct Registry {
        pkts: Box<[Packet]>,
        // packet indices, arranged so that each group is contiguous
        order: Vec<u16>,
        // ranges into `order`
        groups: Vec<Range>,
        cursor: u16,
    }

    impl Registry {
        pub fn new(npkts: usize) -> Self {
            debug_assert!(npkts <= batched::MAX_PACKETS);
            Self {
                pkts: vec![Packet::new(); npkts].into_boxed_slice(),
                order: Vec::with_capacity(npkts),
                groups: Vec::with_capacity(npkts),
                cursor: 0u16,
            }
        }

        pub async fn batched_recv_on(&mut self, sock: &UdpSocket) -> Result<()> {
            let n = batched::recv_some(sock, &mut self.pkts).await?;
            self.cursor = n as u16;
            Ok(())
        }

        pub fn poll_batched_recv_on(&mut self, sock: &UdpSocket, cx: &mut Context<'_>) -> Poll<Result<()>> {
            batched::poll_recv_some(sock, cx, &mut self.pkts).map_ok(|n| self.cursor = n as u16)
        }

        pub fn group_by_addr(&mut self) {
            let n = self.cursor as usize;
            group_by_inner(&self.pkts[..n], &mut self.order, &mut self.groups, |a, b| {
                a.addr == b.addr
            });
        }

        /// Iterate over groups, packets of a group are yielded in arrival order.
        pub fn group_iter<'a>(
            &'a self,
        ) -> impl Iterator<Item = impl ExactSizeIterator<Item = &'a Packet> + Clone + 'a> + 'a {
            self.groups.iter().map(move |&Range { start, end }| {
                self.order[start as usize..end as usize]
                    .iter()
                    .map(move |&i| &self.pkts[i as usize])
            })
        }

        pub fn iter(&self) -> std::slice::Iter<'_, Packet> {
            self.pkts[..self.cursor as usize].iter()
        }

        pub const fn count(&self) -> usize {
            self.cursor as usize
        }
    }

    /// Group equal items without moving them: `order` receives the indices of `data`,
    /// and each range in `groups` covers one group within `order`.
    ///
    /// Grouping is stable: groups are sorted by first appearance, and items of
    /// a group keep their relative order.
    fn group_by_inner<T, F>(data: &[T], order: &mut Vec<u16>, groups: &mut Vec<Range>, eq: F)
    where
        F: Fn(&T, &T) -> bool,
    {
        let maxn = data.len();
        order.clear();
        order.extend(0..maxn as u16);
        groups.clear();

        let mut beg = 0;
        while beg < maxn {
            let head = &data[order[beg] as usize];
            let mut end = beg + 1;
            for probe in beg + 1..maxn {
                if eq(&data[order[probe] as usize], head) {
                    // rotate rather than swap, so that skipped items stay in order
                    order[end..=probe].rotate_right(1);
                    end += 1;
                }
            }
            groups.push(beg as _..end as _);
            beg = end;
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        // items are (addr, seq)
        fn group(data: &[(u8, u8)]) -> Vec<Vec<(u8, u8)>> {
            let (mut order, mut groups) = (Vec::new(), Vec::new());
            group_by_inner(data, &mut order, &mut groups, |a, b| a.0 == b.0);
            groups
                .into_iter()
                .map(|Range { start, end }| {
                    order[start as usize..end as usize]
                        .iter()
                        .map(|&i| data[i as usize])
                        .collect()
                })
                .collect()
        }

        // reference implementation: stable, groups sorted by first appearance
        fn expect(data: &[(u8, u8)]) -> Vec<Vec<(u8, u8)>> {
            let mut out: Vec<Vec<(u8, u8)>> = Vec::new();
            for &x in data {
                match out.iter_mut().find(|g| g[0].0 == x.0) {
                    Some(g) => g.push(x),
                    None => out.push(vec![x]),
                }
            }
            out
        }

        #[test]
        fn group_empty_and_single() {
            assert!(group(&[]).is_empty());
            assert_eq!(group(&[(0, 0)]), [[(0, 0)]]);
        }

        #[test]
        fn group_interleaved_keeps_order() {
            let data = [(0, 0), (1, 0), (0, 1), (1, 1), (0, 2), (1, 2), (0, 3), (1, 3)];
            assert_eq!(
                group(&data),
                [[(0, 0), (0, 1), (0, 2), (0, 3)], [(1, 0), (1, 1), (1, 2), (1, 3)]]
            );

            let data = [(0, 0), (1, 0), (2, 0), (0, 1), (2, 1), (1, 1), (1, 2), (0, 2), (2, 2)];
            assert_eq!(group(&data), expect(&data));
        }

        #[test]
        fn group_full_batch() {
            for naddr in [1, 2, 3, 7, batched::MAX_PACKETS] {
                let data: Vec<(u8, u8)> = (0..batched::MAX_PACKETS)
                    .map(|i| (((i * 5 + i / 3) % naddr) as u8, i as u8))
                    .collect();
                assert_eq!(group(&data), expect(&data), "naddr = {}", naddr);
            }
        }

        #[test]
        fn group_reuses_buffers() {
            let (mut order, mut groups) = (Vec::with_capacity(4), Vec::with_capacity(4));
            for data in [[0, 1, 0, 1], [0, 1, 2, 3], [0, 0, 0, 0]] {
                let ptrs = (order.as_ptr(), groups.as_ptr());
                group_by_inner(&data, &mut order, &mut groups, |a, b| a == b);
                assert_eq!(ptrs, (order.as_ptr(), groups.as_ptr()));
            }
            assert_eq!(order, [0, 1, 2, 3]);
            assert_eq!(groups.len(), 1);
        }
    }
}

pub async fn associate_and_relay(
    lis: Ref<UdpSocket>,
    rname: Ref<RemoteAddr>,
    conn_opts: Ref<ConnectOpts>,
    sockmap: Ref<SockMap>,
    proxy_dst: Option<SocketAddr>,
) -> Result<()> {
    let mut registry = Registry::new(batched::MAX_PACKETS);

    loop {
        registry.batched_recv_on(&lis).await?;
        log::debug!("[udp]entry batched recvfrom[{}]", registry.count());
        let raddr = resolve_addr(&rname).await?.iter().next().unwrap();
        log::debug!("[udp]{} resolved as {}", *rname, raddr);

        registry.group_by_addr();
        for pkts in registry.group_iter() {
            let laddr = pkts.clone().next().unwrap().addr.clone().into();
            let found = sockmap.find_or_insert(&laddr, || {
                let s = Arc::new(socket::associate(&raddr, &conn_opts)?);
                tokio::spawn(send_back(lis, laddr, s.clone(), conn_opts, sockmap));
                log::info!("[udp]new association {} => {} as {}", laddr, *rname, raddr);
                Result::Ok(s)
            })?;
            let Some(rsock) = found else {
                log::debug!("[udp]too many associations, drop packets from {}", laddr);
                continue;
            };
            let header = proxy_dst.map(|dst| Header::new(laddr, dst));
            let header = header.as_ref().map_or(&[][..], Header::as_bytes);
            let raddr: SockAddrStore = raddr.into();
            batched::send_all(&rsock, pkts.map(|x| x.ref_with_header(&raddr, header))).await?;
        }
    }
}

async fn send_back(
    lsock: Ref<UdpSocket>,
    laddr: SocketAddr,
    rsock: Arc<UdpSocket>,
    conn_opts: Ref<ConnectOpts>,
    sockmap: Ref<SockMap>,
) {
    let timeout = conn_opts.associate_timeout;
    let laddr_s: SockAddrStore = laddr.into();

    loop {
        // returned to the cache at the end of each iteration
        let registry = match timeoutfut(pool::recv_pooled(&rsock), timeout).await {
            Err(_) => {
                log::debug!("[udp]rear recvfrom timeout");
                break;
            }
            Ok(Err(e)) => {
                log::error!("[udp]rear recvfrom failed: {}", e);
                break;
            }
            Ok(Ok(registry)) => {
                log::debug!("[udp]rear batched recvfrom[{}]", registry.count());
                registry
            }
        };

        let pkts = registry.iter().map(|pkt| pkt.ref_with_addr(&laddr_s));
        if let Err(e) = batched::send_all(&lsock, pkts).await {
            log::error!("[udp]failed to sendto client{}: {}", laddr, e);
            break;
        }
    }

    sockmap.remove(&laddr);
    log::debug!("[udp]remove association for {}", laddr);
}

/// Receive buffers shared by all associations.
///
/// A buffer holds [`batched::MAX_PACKETS`] packets (about 200 KB), which is too much to be owned
/// by each association. Instead it is borrowed once the socket is readable, and given back as soon
/// as the batch has been sent.
mod pool {
    use super::*;
    use std::cell::RefCell;
    use std::ops::{Deref, DerefMut};

    // idle buffers kept by each worker thread
    const MAX_CACHED: usize = 2;

    thread_local! {
        static CACHE: RefCell<Vec<Registry>> = const { RefCell::new(Vec::new()) };
    }

    pub struct Pooled(Option<Registry>);

    impl Pooled {
        fn take() -> Self {
            let cached = CACHE.with(|cache| cache.borrow_mut().pop());
            Self(Some(cached.unwrap_or_else(|| Registry::new(batched::MAX_PACKETS))))
        }
    }

    impl Drop for Pooled {
        fn drop(&mut self) {
            if let Some(registry) = self.0.take() {
                // the cache is gone if the thread is exiting
                let _ = CACHE.try_with(|cache| {
                    let mut cache = cache.borrow_mut();
                    if cache.len() < MAX_CACHED {
                        cache.push(registry)
                    }
                });
            }
        }
    }

    impl Deref for Pooled {
        type Target = Registry;

        fn deref(&self) -> &Registry {
            self.0.as_ref().unwrap()
        }
    }

    impl DerefMut for Pooled {
        fn deref_mut(&mut self) -> &mut Registry {
            self.0.as_mut().unwrap()
        }
    }

    /// Receive a batch from `sock`, without holding any buffer while waiting for it.
    pub async fn recv_pooled(sock: &UdpSocket) -> Result<Pooled> {
        std::future::poll_fn(|cx| {
            let mut buf = Pooled::take();
            // `buf` goes back to the cache here if nothing is ready
            buf.poll_batched_recv_on(sock, cx).map_ok(|()| buf)
        })
        .await
    }
}
