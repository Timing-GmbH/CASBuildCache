//! Benchmark tests for CAS Build Cache storage operations
//!
//! Run with: cargo bench

use cas_build_cache::hash::{hash_blob, hash_object, CasId};
use cas_build_cache::storage::memory::{MemoryCasStore, MemoryKvStore};
use cas_build_cache::storage::{CasObject, CasStore, KvStore, KvValue};
use criterion::{criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use std::collections::HashMap;
use std::path::PathBuf;
use tokio::runtime::Runtime;

/// Create test data of the specified size
fn create_test_data(size: usize) -> Vec<u8> {
    (0..size).map(|i| (i % 256) as u8).collect()
}

/// Create a KV value with multiple entries
fn create_kv_value(num_entries: usize, entry_size: usize) -> KvValue {
    let mut entries = HashMap::new();
    for i in 0..num_entries {
        entries.insert(format!("entry_{}", i), create_test_data(entry_size));
    }
    KvValue { entries }
}

// ============================================================================
// Hash Benchmarks
// ============================================================================

fn bench_hash_blob(c: &mut Criterion) {
    let mut group = c.benchmark_group("hash_blob");

    for size in [100, 1024, 10 * 1024, 100 * 1024, 1024 * 1024].iter() {
        let data = create_test_data(*size);
        group.throughput(Throughput::Bytes(*size as u64));
        group.bench_with_input(BenchmarkId::from_parameter(size), &data, |b, data| {
            b.iter(|| hash_blob(data));
        });
    }

    group.finish();
}

fn bench_hash_object(c: &mut Criterion) {
    let mut group = c.benchmark_group("hash_object");

    // Benchmark with different numbers of references
    let data = create_test_data(1024);
    for num_refs in [0, 1, 5, 10, 50].iter() {
        let references: Vec<CasId> = (0..*num_refs).map(|i| hash_blob(&[i as u8])).collect();

        group.bench_with_input(
            BenchmarkId::new("refs", num_refs),
            &references,
            |b, refs| {
                b.iter(|| hash_object(&data, refs));
            },
        );
    }

    group.finish();
}

fn bench_hash_object_data_sizes(c: &mut Criterion) {
    let mut group = c.benchmark_group("hash_object_data_sizes");

    // Fixed number of references, varying data sizes
    let references: Vec<CasId> = (0..5).map(|i| hash_blob(&[i as u8])).collect();

    for size in [100, 1024, 10 * 1024, 100 * 1024].iter() {
        let data = create_test_data(*size);
        group.throughput(Throughput::Bytes(*size as u64));
        group.bench_with_input(BenchmarkId::from_parameter(size), &data, |b, data| {
            b.iter(|| hash_object(data, &references));
        });
    }

    group.finish();
}

// ============================================================================
// CAS Store Benchmarks (Memory Backend)
// ============================================================================

fn bench_cas_save_blob(c: &mut Criterion) {
    let rt = Runtime::new().unwrap();
    let mut group = c.benchmark_group("cas_save_blob");

    for size in [100, 1024, 10 * 1024, 100 * 1024].iter() {
        let data = create_test_data(*size);
        group.throughput(Throughput::Bytes(*size as u64));
        group.bench_with_input(BenchmarkId::from_parameter(size), &data, |b, data| {
            b.to_async(&rt).iter_with_setup(
                || MemoryCasStore::new(PathBuf::from("/tmp/bench")),
                |store| async move { store.save_blob(data, None).await.unwrap() },
            );
        });
    }

    group.finish();
}

fn bench_cas_load_blob(c: &mut Criterion) {
    let rt = Runtime::new().unwrap();
    let mut group = c.benchmark_group("cas_load_blob");

    for size in [100, 1024, 10 * 1024, 100 * 1024].iter() {
        let data = create_test_data(*size);

        group.throughput(Throughput::Bytes(*size as u64));
        group.bench_with_input(BenchmarkId::from_parameter(size), &data, |b, data| {
            // Setup: create store and save the blob once
            let store = MemoryCasStore::new(PathBuf::from("/tmp/bench"));
            let id = rt.block_on(async { store.save_blob(data, None).await.unwrap().0 });

            b.to_async(&rt).iter(|| async { store.load_blob(&id).await.unwrap() });
        });
    }

    group.finish();
}

fn bench_cas_put_object(c: &mut Criterion) {
    let rt = Runtime::new().unwrap();
    let mut group = c.benchmark_group("cas_put_object");

    // Varying number of references with fixed data size
    let data = create_test_data(1024);

    for num_refs in [0, 1, 5, 10].iter() {
        let references: Vec<CasId> = (0..*num_refs).map(|i| hash_blob(&[i as u8])).collect();

        let object = CasObject {
            data: data.clone(),
            references: references.clone(),
        };

        group.bench_with_input(BenchmarkId::new("refs", num_refs), &object, |b, object| {
            b.to_async(&rt).iter_with_setup(
                || MemoryCasStore::new(PathBuf::from("/tmp/bench")),
                |store| {
                    let obj = object.clone();
                    async move { store.put_object(&obj, None).await.unwrap() }
                },
            );
        });
    }

    group.finish();
}

fn bench_cas_get_object(c: &mut Criterion) {
    let rt = Runtime::new().unwrap();
    let mut group = c.benchmark_group("cas_get_object");

    for num_refs in [0, 1, 5, 10].iter() {
        let data = create_test_data(1024);
        let references: Vec<CasId> = (0..*num_refs).map(|i| hash_blob(&[i as u8])).collect();

        let object = CasObject { data, references };

        group.bench_with_input(BenchmarkId::new("refs", num_refs), &object, |b, object| {
            // Setup: create store and save the object once
            let store = MemoryCasStore::new(PathBuf::from("/tmp/bench"));
            let id = rt.block_on(async { store.put_object(object, None).await.unwrap().0 });

            b.to_async(&rt)
                .iter(|| async { store.get_object(&id).await.unwrap() });
        });
    }

    group.finish();
}

fn bench_cas_exists(c: &mut Criterion) {
    let rt = Runtime::new().unwrap();
    let mut group = c.benchmark_group("cas_exists");

    let data = create_test_data(1024);

    // Benchmark checking existing entry
    group.bench_function("existing", |b| {
        let store = MemoryCasStore::new(PathBuf::from("/tmp/bench"));
        let id = rt.block_on(async { store.save_blob(&data, None).await.unwrap().0 });

        b.to_async(&rt)
            .iter(|| async { store.exists(&id).await.unwrap() });
    });

    // Benchmark checking non-existing entry
    group.bench_function("non_existing", |b| {
        let store = MemoryCasStore::new(PathBuf::from("/tmp/bench"));
        let non_existent_id = hash_blob(b"non_existent");

        b.to_async(&rt)
            .iter(|| async { store.exists(&non_existent_id).await.unwrap() });
    });

    group.finish();
}

// ============================================================================
// KV Store Benchmarks (Memory Backend)
// ============================================================================

fn bench_kv_put(c: &mut Criterion) {
    let rt = Runtime::new().unwrap();
    let mut group = c.benchmark_group("kv_put");

    // Varying number of entries in the value
    for num_entries in [1, 5, 10, 20].iter() {
        let value = create_kv_value(*num_entries, 64);

        group.bench_with_input(
            BenchmarkId::new("entries", num_entries),
            &value,
            |b, value| {
                b.to_async(&rt).iter_with_setup(
                    || {
                        let store = MemoryKvStore::new(false);
                        let key: Vec<u8> = (0..32).map(|i| i as u8).collect();
                        (store, key)
                    },
                    |(store, key)| {
                        let v = value.clone();
                        async move { store.put(&key, &v, None).await.unwrap() }
                    },
                );
            },
        );
    }

    group.finish();
}

fn bench_kv_put_entry_sizes(c: &mut Criterion) {
    let rt = Runtime::new().unwrap();
    let mut group = c.benchmark_group("kv_put_entry_sizes");

    // Fixed number of entries, varying entry sizes
    for entry_size in [64, 256, 1024, 4096].iter() {
        let value = create_kv_value(5, *entry_size);
        let total_size = 5 * entry_size;

        group.throughput(Throughput::Bytes(total_size as u64));
        group.bench_with_input(
            BenchmarkId::from_parameter(entry_size),
            &value,
            |b, value| {
                b.to_async(&rt).iter_with_setup(
                    || {
                        let store = MemoryKvStore::new(false);
                        let key: Vec<u8> = (0..32).map(|i| i as u8).collect();
                        (store, key)
                    },
                    |(store, key)| {
                        let v = value.clone();
                        async move { store.put(&key, &v, None).await.unwrap() }
                    },
                );
            },
        );
    }

    group.finish();
}

fn bench_kv_get(c: &mut Criterion) {
    let rt = Runtime::new().unwrap();
    let mut group = c.benchmark_group("kv_get");

    for num_entries in [1, 5, 10, 20].iter() {
        let value = create_kv_value(*num_entries, 64);
        let key: Vec<u8> = (0..32).map(|i| i as u8).collect();

        group.bench_with_input(
            BenchmarkId::new("entries", num_entries),
            &value,
            |b, value| {
                // Setup: create store and put the value once
                let store = MemoryKvStore::new(false);
                rt.block_on(async { store.put(&key, value, None).await.unwrap() });

                b.to_async(&rt)
                    .iter(|| async { store.get(&key).await.unwrap() });
            },
        );
    }

    group.finish();
}

fn bench_kv_exists(c: &mut Criterion) {
    let rt = Runtime::new().unwrap();
    let mut group = c.benchmark_group("kv_exists");

    let key: Vec<u8> = (0..32).map(|i| i as u8).collect();
    let value = create_kv_value(5, 64);

    // Benchmark checking existing entry
    group.bench_function("existing", |b| {
        let store = MemoryKvStore::new(false);
        rt.block_on(async { store.put(&key, &value, None).await.unwrap() });

        b.to_async(&rt)
            .iter(|| async { store.exists(&key).await.unwrap() });
    });

    // Benchmark checking non-existing entry
    group.bench_function("non_existing", |b| {
        let store = MemoryKvStore::new(false);
        let non_existent_key: Vec<u8> = (100..132).map(|i| i as u8).collect();

        b.to_async(&rt)
            .iter(|| async { store.exists(&non_existent_key).await.unwrap() });
    });

    group.finish();
}

// ============================================================================
// CasId Operations
// ============================================================================

fn bench_cas_id_operations(c: &mut Criterion) {
    let mut group = c.benchmark_group("cas_id_ops");

    let id = hash_blob(b"test data for id operations");

    group.bench_function("to_hex", |b| {
        b.iter(|| id.to_hex());
    });

    let hex = id.to_hex();
    group.bench_function("from_hex", |b| {
        b.iter(|| CasId::from_hex(&hex).unwrap());
    });

    group.bench_function("prefix1", |b| {
        b.iter(|| id.prefix1());
    });

    group.bench_function("prefix2", |b| {
        b.iter(|| id.prefix2());
    });

    group.bench_function("prefix3", |b| {
        b.iter(|| id.prefix3());
    });

    group.finish();
}

// ============================================================================
// Criterion Groups
// ============================================================================

criterion_group!(
    hash_benches,
    bench_hash_blob,
    bench_hash_object,
    bench_hash_object_data_sizes
);

criterion_group!(
    cas_benches,
    bench_cas_save_blob,
    bench_cas_load_blob,
    bench_cas_put_object,
    bench_cas_get_object,
    bench_cas_exists
);

criterion_group!(
    kv_benches,
    bench_kv_put,
    bench_kv_put_entry_sizes,
    bench_kv_get,
    bench_kv_exists
);

criterion_group!(cas_id_benches, bench_cas_id_operations);

criterion_main!(hash_benches, cas_benches, kv_benches, cas_id_benches);
