//! UDP relay entrance.

mod socket;
mod sockmap;
mod middle;
mod batched;
mod header;

use std::io::Result;

use crate::trick::Ref;
use crate::endpoint::Endpoint;

use sockmap::SockMap;
use middle::associate_and_relay;

/// Launch a udp relay.
pub async fn run_udp(endpoint: Endpoint) -> Result<()> {
    let Endpoint {
        laddr,
        raddr,
        bind_opts,
        conn_opts,
        ..
    } = endpoint;

    let sockmap = SockMap::new(conn_opts.max_associations);

    let lis = socket::bind(&laddr, bind_opts).unwrap_or_else(|e| panic!("[udp]failed to bind {}: {}", laddr, e));

    // destination address written into PROXY headers, None if disabled
    #[cfg(feature = "proxy")]
    let proxy_dst = conn_opts
        .proxy_opts
        .send_proxy_udp
        .then(|| lis.local_addr().unwrap_or(laddr));
    #[cfg(not(feature = "proxy"))]
    let proxy_dst = None;

    let lis = Ref::new(&lis);
    let raddr = Ref::new(&raddr);
    let conn_opts = Ref::new(&conn_opts);
    let sockmap = Ref::new(&sockmap);
    loop {
        if let Err(e) = associate_and_relay(lis, raddr, conn_opts, sockmap, proxy_dst).await {
            log::error!("[udp]error: {}", e);
        }
    }
}
