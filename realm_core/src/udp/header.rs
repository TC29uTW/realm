//! PROXY protocol v2 header for UDP.
//!
//! Every datagram sent to the remote peer carries its own header, followed by the payload.
//! Version 1 cannot describe UDP, so only version 2 is produced.
//!
//! See: <https://www.haproxy.org/download/3.0/doc/proxy-protocol.txt>

use std::net::{IpAddr, Ipv6Addr, SocketAddr};

const SIGNATURE: [u8; 12] = *b"\r\n\r\n\0\r\nQUIT\n";

/// Version 2, command PROXY.
const VERSION_COMMAND: u8 = 0x21;

/// AF_INET, DGRAM.
const UDP_OVER_IPV4: u8 = 0x12;

/// AF_INET6, DGRAM.
const UDP_OVER_IPV6: u8 = 0x22;

/// Signature, version and command, family and protocol, length.
const PREFIX_LEN: usize = 16;

/// Size of the largest header, which is the IPv6 one.
pub const MAX_HEADER_LEN: usize = PREFIX_LEN + 36;

/// An encoded header, stored inline.
#[derive(Debug, Clone, Copy)]
pub struct Header {
    buf: [u8; MAX_HEADER_LEN],
    len: usize,
}

impl Header {
    /// Describe a datagram sent from `src` to `dst`.
    pub fn new(src: SocketAddr, dst: SocketAddr) -> Self {
        let mut header = Self {
            buf: [0u8; MAX_HEADER_LEN],
            len: PREFIX_LEN,
        };

        let family = match (src.ip(), dst.ip()) {
            (IpAddr::V4(src_ip), IpAddr::V4(dst_ip)) => {
                header.put(&src_ip.octets());
                header.put(&dst_ip.octets());
                UDP_OVER_IPV4
            }
            // both addresses must belong to one family
            (src_ip, dst_ip) => {
                header.put(&to_ipv6(src_ip).octets());
                header.put(&to_ipv6(dst_ip).octets());
                UDP_OVER_IPV6
            }
        };
        header.put(&src.port().to_be_bytes());
        header.put(&dst.port().to_be_bytes());

        let addr_len = (header.len - PREFIX_LEN) as u16;
        header.buf[..12].copy_from_slice(&SIGNATURE);
        header.buf[12] = VERSION_COMMAND;
        header.buf[13] = family;
        header.buf[14..16].copy_from_slice(&addr_len.to_be_bytes());
        header
    }

    #[inline]
    pub fn as_bytes(&self) -> &[u8] {
        &self.buf[..self.len]
    }

    fn put(&mut self, bytes: &[u8]) {
        self.buf[self.len..self.len + bytes.len()].copy_from_slice(bytes);
        self.len += bytes.len();
    }
}

fn to_ipv6(ip: IpAddr) -> Ipv6Addr {
    match ip {
        IpAddr::V4(ip) => ip.to_ipv6_mapped(),
        IpAddr::V6(ip) => ip,
    }
}
