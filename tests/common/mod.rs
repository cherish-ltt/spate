#![allow(dead_code)]

pub mod rtt_proxy;

use std::net::SocketAddr;
use std::time::Duration;

use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use sha2::{Digest, Sha256};
use spate_udp::{Endpoint, EndpointConfig};

pub const IO_TIMEOUT: Duration = Duration::from_secs(10);

pub fn make_payload(seed: u64, len: usize) -> Vec<u8> {
    let mut rng = StdRng::seed_from_u64(seed);
    let mut data = vec![0u8; len];
    rng.fill(data.as_mut_slice());
    data
}

pub fn sha256_digest(data: &[u8]) -> Vec<u8> {
    Sha256::digest(data).to_vec()
}

pub async fn bind_pair(
    server_cfg: EndpointConfig,
    client_cfg: EndpointConfig,
) -> (Endpoint, Endpoint, SocketAddr) {
    let server =
        Endpoint::bind_with_config("127.0.0.1:0", server_cfg).await.expect("bind server endpoint");
    let server_addr = server.local_addr().expect("read server local address");
    let client =
        Endpoint::bind_with_config("127.0.0.1:0", client_cfg).await.expect("bind client endpoint");
    (server, client, server_addr)
}
