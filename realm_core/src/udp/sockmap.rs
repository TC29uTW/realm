use std::net::SocketAddr;
use std::sync::{Arc, RwLock};
use std::sync::atomic::{AtomicBool, Ordering};
use std::collections::HashMap;

use tokio::net::UdpSocket;

pub struct SockMap {
    map: RwLock<HashMap<SocketAddr, Arc<UdpSocket>>>,
    // 0 means unlimited
    max: usize,
    // whether the limit has been reported
    full: AtomicBool,
}

impl SockMap {
    pub fn new(max: usize) -> Self {
        Self {
            map: RwLock::new(HashMap::new()),
            max,
            full: AtomicBool::new(false),
        }
    }

    #[inline]
    fn is_full(&self) -> bool {
        self.max != 0 && self.map.read().unwrap().len() >= self.max
    }

    #[inline]
    pub fn find(&self, addr: &SocketAddr) -> Option<Arc<UdpSocket>> {
        // fetch the lock

        let sockmap = self.map.read().unwrap();

        sockmap.get(addr).cloned()

        // drop the lock
    }

    #[inline]
    pub fn insert(&self, addr: SocketAddr, socket: Arc<UdpSocket>) {
        // fetch the lock
        let mut sockmap = self.map.write().unwrap();

        let _ = sockmap.insert(addr, socket);

        // drop the lock
    }

    /// Returns `None` if `addr` is new and the map is full.
    ///
    /// The limit holds as long as there is a single inserter, while removals may be concurrent.
    #[inline]
    pub fn find_or_insert<E, F>(&self, addr: &SocketAddr, f: F) -> Result<Option<Arc<UdpSocket>>, E>
    where
        F: Fn() -> Result<Arc<UdpSocket>, E>,
    {
        match self.find(addr) {
            Some(x) => Ok(Some(x)),
            None if self.is_full() => {
                if !self.full.swap(true, Ordering::Relaxed) {
                    log::warn!("[udp]reached {} associations, drop packets from new clients", self.max);
                }
                Ok(None)
            }
            None => {
                self.full.store(false, Ordering::Relaxed);
                let socket = f()?;
                self.insert(*addr, Arc::clone(&socket));
                Ok(Some(socket))
            }
        }
    }

    #[inline]
    pub fn remove(&self, addr: &SocketAddr) {
        // fetch the lock
        let mut sockmap = self.map.write().unwrap();

        let _ = sockmap.remove(addr);

        // drop the lock
    }
}
