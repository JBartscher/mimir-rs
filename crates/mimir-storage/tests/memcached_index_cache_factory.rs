#![allow(clippy::unwrap_used)]
//! Regression for pkg/storage/tsdb/indexcache/cache.go: newMemcachedIndexCache.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use mimir_storage::tsdb_blocks::indexcache::{
    cache::{new_index_cache, new_index_cache_from_config},
    BackendMemcached, IndexCacheConfig, MemcachedIndexCacheConfig,
};
use prometheus::Registry;
use ulid::Ulid;

#[tokio::test(flavor = "current_thread")]
async fn independent_factory_instances_share_memcached() {
    let server = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = server.local_addr().unwrap().to_string();
    let block = Ulid::from(123u128);
    let key = format!("S:tenant:{block}:42");
    let (stored, wait_for_store) = mpsc::channel();
    let serve = thread::spawn(move || {
        let (socket, _) = server.accept().unwrap();
        let mut writer = BufReader::new(socket);
        let mut line = String::new();
        writer.read_line(&mut line).unwrap();
        assert_eq!(line, format!("set {key} 0 90 4\r\n"));
        let mut payload = [0; 6];
        writer.read_exact(&mut payload).unwrap();
        assert_eq!(&payload, b"\xff\0\r\n\r\n");
        writer.get_mut().write_all(b"STORED\r\n").unwrap();
        stored.send(()).unwrap();

        let (socket, _) = server.accept().unwrap();
        let mut reader = BufReader::new(socket);
        line.clear();
        reader.read_line(&mut line).unwrap();
        assert_eq!(line, format!("gets {key}\r\n"));
        let out = reader.get_mut();
        write!(out, "VALUE {key} 0 4 1\r\n").unwrap();
        out.write_all(&payload).unwrap();
        out.write_all(b"END\r\n").unwrap();
    });

    let writer = new_index_cache(
        &IndexCacheConfig {
            backend: BackendMemcached.into(),
            memcached: MemcachedIndexCacheConfig {
                addresses: vec![address.clone()],
            },
            ..Default::default()
        },
        None,
    )
    .unwrap();
    let registry = Registry::new();
    let reader = new_index_cache_from_config(
        &mimir_config::IndexCacheConfig {
            backend: BackendMemcached.into(),
            memcached: mimir_config::MemcachedClientConfig {
                addresses: address,
                timeout: mimir_config::GoDuration::from_secs(5),
                ..Default::default()
            },
            ..Default::default()
        },
        Some(&registry),
    )
    .unwrap();

    writer.StoreSeriesForRef(
        "tenant",
        block,
        42,
        b"\xff\0\r\n".to_vec(),
        Duration::from_secs(90),
    );
    wait_for_store.recv_timeout(Duration::from_secs(5)).unwrap();
    let (hits, misses) = reader.FetchMultiSeriesForRefs(&(), "tenant", block, &[42]);
    assert!(misses.is_empty());
    assert_eq!(hits[&42].as_slice(), b"\xff\0\r\n");
    serve.join().unwrap();
    assert!(registry
        .gather()
        .iter()
        .any(|mf| mf.get_name() == "thanos_cache_client_info"));
}
