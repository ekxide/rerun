use anyhow::Result;
use iceoryx2::port::update_connections::UpdateConnections;
#[cfg(feature = "iceoryx")]
use iceoryx2::prelude::*;
use re_chunk::{Chunk, RowId};
use re_grpc_client::write::{Client, ClientConnectionState, Options};
use re_grpc_server::{ServerListener, ServerOptions};
use re_log_encoding::ToApplication;
use re_log_encoding::ToTransport;
use re_log_encoding::rrd::Compression;
use re_log_msg::LogMsg;
use re_log_types::{StoreId, StoreKind, build_frame_nr};
use re_protos::external::prost::Message;
use re_sdk_types::{
    ComponentDescriptor,
    archetypes::Points3D,
    external::arrow::{
        array::{ArrayRef, Float32Array, ListArray, StringArray, StructArray},
        buffer::OffsetBuffer,
        datatypes::{DataType, Field},
    },
};
use re_sorbet;
use std::sync::mpsc;
use std::sync::{Arc, Barrier, LazyLock, OnceLock};
use std::thread;
use std::time::Duration;
use std::time::Instant;
const AMMOUNT: u32 = 200;
const RUNS: u32 = 400;
static BENCHMARK_STORE_ID: LazyLock<StoreId> =
    LazyLock::new(|| StoreId::random(StoreKind::Recording, "iceoryx2_benchmark"));
fn main() -> anyhow::Result<()> {
    println!("small LogMsg");
    println!("----------------------------------------------");
    run_benchmark_1_small(RUNS);
    run_benchmark_2_small(RUNS);
    run_benchmark_3_small(RUNS);
    run_benchmark_4_small(RUNS);
    run_benchmark_5_small(RUNS);
    run_benchmark_grpc_small(RUNS);
    println!("big LogMsg");
    println!("----------------------------------------------");
    run_benchmark_1_big(RUNS);
    run_benchmark_2_big(RUNS);
    run_benchmark_3_big(RUNS);
    run_benchmark_4_big(RUNS);
    run_benchmark_5_big(RUNS);
    run_benchmark_grpc_big(RUNS);
    println!("nested LogMsg");
    println!("----------------------------------------------");
    run_benchmark_1_nested(RUNS);
    run_benchmark_2_nested(RUNS);
    run_benchmark_3_nested(RUNS);
    run_benchmark_4_nested(RUNS);
    run_benchmark_5_nested(RUNS);
    run_benchmark_grpc_nested(RUNS);

    Ok(())
}

fn benchmark_1_small() -> Duration {
    let barrier = Arc::new(Barrier::new(2));
    let start_time = Arc::new(OnceLock::<Instant>::new());
    let barrier_t1 = Arc::clone(&barrier);
    let start_time_t1 = Arc::clone(&start_time);
    let barrier_t2 = Arc::clone(&barrier);
    let start_time_t2 = Arc::clone(&start_time);
    let (done_tx, done_rx) = std::sync::mpsc::sync_channel::<()>(1);

    let t1 = std::thread::spawn(move || {
        let node = NodeBuilder::new()
            .create::<iceoryx2::service::ipc_threadsafe::Service>()
            .unwrap();

        let service = node
            .service_builder(&"benchmark_1".try_into().unwrap())
            .publish_subscribe::<[u8]>()
            .subscriber_max_buffer_size(200)
            .enable_safe_overflow(false)
            .open_or_create()
            .unwrap();

        let publisher = service
            .publisher_builder()
            .initial_max_slice_len(4 * 1024 * 1024)
            .create()
            .unwrap();

        let log_msgs = log_msg_vector_builder(AMMOUNT);
        barrier_t1.wait();
        publisher.update_connections().unwrap();
        barrier_t1.wait();

        start_time_t1.set(Instant::now()).unwrap();

        //--------------------------
        for log_msg in log_msgs {
            let mut encoder = re_log_encoding::Encoder::local().unwrap();

            encoder.append(&log_msg).unwrap();
            encoder.finish().unwrap();

            let bytes = encoder.into_inner().unwrap();

            let sample = publisher.loan_slice_uninit(bytes.len()).unwrap();

            let sample = sample.write_from_slice(&bytes);

            sample.send().unwrap();
            //println!("versendet t1");
        }
        done_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("Subscriber hat nicht rechtzeitig bestätigt");
    });
    let t2 = std::thread::spawn(move || -> Duration {
        let node = NodeBuilder::new()
            .create::<iceoryx2::service::ipc_threadsafe::Service>()
            .unwrap();

        let service = node
            .service_builder(&"benchmark_1".try_into().unwrap())
            .publish_subscribe::<[u8]>()
            .subscriber_max_buffer_size(200)
            .enable_safe_overflow(false)
            .open_or_create()
            .unwrap();

        let subscriber = service
            .subscriber_builder()
            .buffer_size(200)
            .create()
            .unwrap();
        let mut counter = 0;
        let timeout = Duration::from_secs(5);
        barrier_t2.wait();
        subscriber.update_connections().unwrap();
        barrier_t2.wait();
        loop {
            if let Some(start) = start_time_t2.get() {
                if start.elapsed() > timeout {
                    panic!("Benchmark-Timeout: {counter}/{AMMOUNT} Nachrichten");
                }
            }
            while let Some(sample) = subscriber.receive().unwrap() {
                let bytes = sample.payload();
                let cursor = std::io::Cursor::new(bytes);
                let reader = std::io::BufReader::new(cursor);
                let decoder = re_log_encoding::DecoderApp::decode_eager(reader).unwrap();
                for msg in decoder {
                    let msg = msg.unwrap();
                    counter += 1;
                    //println!("erhalten {counter}");
                }
                if counter == AMMOUNT {
                    let elapsed = start_time_t2.get().unwrap().elapsed();

                    done_tx.send(()).unwrap();

                    return elapsed;
                }
            }
        }
    });

    let duration = t2.join().unwrap();
    t1.join().unwrap();

    duration
}
fn run_benchmark_1_small(runs: u32) {
    let mut durations: Vec<Duration> = Vec::with_capacity(runs as usize);

    for _ in 0..runs {
        durations.push(benchmark_1_small());
    }

    durations.sort();

    let sum: Duration = durations.iter().sum();
    let average = sum / runs;

    let mid = durations.len() / 2;

    let median = if durations.len() % 2 == 0 {
        (durations[mid - 1] + durations[mid]) / 2
    } else {
        durations[mid]
    };

    println!(
        "Benchmark 1 | Runs: {} | Durchschnitt: {:.3} ms | Median: {:.3} ms",
        runs,
        average.as_secs_f64() * 1000.0,
        median.as_secs_f64() * 1000.0
    );
}
fn benchmark_2_small() -> Duration {
    let barrier = Arc::new(Barrier::new(2));
    let start_time = Arc::new(OnceLock::<Instant>::new());
    let barrier_t1 = Arc::clone(&barrier);
    let start_time_t1 = Arc::clone(&start_time);
    let barrier_t2 = Arc::clone(&barrier);
    let start_time_t2 = Arc::clone(&start_time);
    let (done_tx, done_rx) = std::sync::mpsc::sync_channel::<()>(1);

    let t1 = std::thread::spawn(move || {
        let node = NodeBuilder::new()
            .create::<iceoryx2::service::ipc_threadsafe::Service>()
            .unwrap();

        let service = node
            .service_builder(&"benchmark_2".try_into().unwrap())
            .publish_subscribe::<[u8]>()
            .subscriber_max_buffer_size(200)
            .enable_safe_overflow(false)
            .open_or_create()
            .unwrap();

        let publisher = service
            .publisher_builder()
            .initial_max_slice_len(4 * 1024 * 1024)
            .create()
            .unwrap();

        let log_msgs = log_msg_vector_builder(AMMOUNT);
        barrier_t1.wait();
        publisher.update_connections().unwrap();
        barrier_t1.wait();
        start_time_t1.set(Instant::now()).unwrap();

        //--------------------------
        for log_msg in log_msgs {
            let transport_msg = log_msg.to_transport(Compression::LZ4).unwrap();
            let protobuf_msg: re_protos::log_msg::v1alpha1::LogMsg = transport_msg.into();
            let bytes: Vec<u8> = protobuf_msg.encode_to_vec();

            let sample = publisher.loan_slice_uninit(bytes.len()).unwrap();

            let sample = sample.write_from_slice(&bytes);

            sample.send().unwrap();
            //println!("versendet t3");
        }
        done_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("Subscriber hat nicht rechtzeitig bestätigt");
    });

    let t2 = std::thread::spawn(move || -> Duration {
        let node = NodeBuilder::new()
            .create::<iceoryx2::service::ipc_threadsafe::Service>()
            .unwrap();

        let service = node
            .service_builder(&"benchmark_2".try_into().unwrap())
            .publish_subscribe::<[u8]>()
            .subscriber_max_buffer_size(200)
            .enable_safe_overflow(false)
            .open_or_create()
            .unwrap();

        let subscriber = service
            .subscriber_builder()
            .buffer_size(200)
            .create()
            .unwrap();

        let mut counter = 0;
        let timeout = Duration::from_secs(5);
        let mut app_id_injector = re_log_encoding::CachingApplicationIdInjector::default();
        barrier_t2.wait();
        subscriber.update_connections().unwrap();
        barrier_t2.wait();
        loop {
            if let Some(start) = start_time_t2.get() {
                if start.elapsed() > timeout {
                    panic!("Benchmark-Timeout: {counter}/{AMMOUNT} Nachrichten");
                }
            }
            while let Some(sample) = subscriber.receive().unwrap() {
                let bytes = sample.payload();

                let transport_msg = re_protos::log_msg::v1alpha1::LogMsg::decode(bytes).unwrap();

                let msg = transport_msg
                    .to_application((&mut app_id_injector, None))
                    .unwrap();

                counter += 1;
                //println!("erhalten {counter}");
                if counter == AMMOUNT {
                    let elapsed = start_time_t2.get().unwrap().elapsed();

                    done_tx.send(()).unwrap();

                    return elapsed;
                }
            }
        }
    });

    let duration = t2.join().unwrap();
    t1.join().unwrap();

    duration
}
fn run_benchmark_2_small(runs: u32) {
    let mut durations: Vec<Duration> = Vec::with_capacity(runs as usize);

    for _ in 0..runs {
        durations.push(benchmark_2_small());
    }

    durations.sort();

    let sum: Duration = durations.iter().sum();
    let average = sum / runs;

    let mid = durations.len() / 2;

    let median = if durations.len() % 2 == 0 {
        (durations[mid - 1] + durations[mid]) / 2
    } else {
        durations[mid]
    };

    println!(
        "Benchmark 2 | Runs: {} | Durchschnitt: {:.3} ms | Median: {:.3} ms",
        runs,
        average.as_secs_f64() * 1000.0,
        median.as_secs_f64() * 1000.0
    );
}
fn benchmark_3_small() -> Duration {
    let barrier = Arc::new(Barrier::new(2));
    let start_time = Arc::new(OnceLock::<Instant>::new());
    let barrier_t1 = Arc::clone(&barrier);
    let start_time_t1 = Arc::clone(&start_time);
    let barrier_t2 = Arc::clone(&barrier);
    let start_time_t2 = Arc::clone(&start_time);
    let (done_tx, done_rx) = std::sync::mpsc::sync_channel::<()>(1);

    let t1 = std::thread::spawn(move || {
        let node = NodeBuilder::new()
            .create::<iceoryx2::service::ipc_threadsafe::Service>()
            .unwrap();

        let service = node
            .service_builder(&"benchmark_3".try_into().unwrap())
            .publish_subscribe::<[u8]>()
            .subscriber_max_buffer_size(200)
            .enable_safe_overflow(false)
            .open_or_create()
            .unwrap();

        let publisher = service
            .publisher_builder()
            .initial_max_slice_len(4 * 1024 * 1024)
            .create()
            .unwrap();

        let log_msgs = log_msg_vector_builder(AMMOUNT);
        barrier_t1.wait();
        publisher.update_connections().unwrap();
        barrier_t1.wait();
        start_time_t1.set(Instant::now()).unwrap();

        for log_msg in log_msgs {
            let transport_msg = log_msg.to_transport(Compression::LZ4).unwrap();
            let protobuf_msg: re_protos::log_msg::v1alpha1::LogMsg = transport_msg.into();
            let encoded_len = protobuf_msg.encoded_len();

            let mut sample = publisher.loan_slice(encoded_len).unwrap();

            {
                let mut buffer = sample.payload_mut();
                protobuf_msg.encode(&mut buffer).unwrap();
            }

            sample.send().unwrap();
            //println!("versendet t5");
        }
        done_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("Subscriber hat nicht rechtzeitig bestätigt");
    });

    let t2 = std::thread::spawn(move || -> Duration {
        let node = NodeBuilder::new()
            .create::<iceoryx2::service::ipc_threadsafe::Service>()
            .unwrap();

        let service = node
            .service_builder(&"benchmark_3".try_into().unwrap())
            .publish_subscribe::<[u8]>()
            .subscriber_max_buffer_size(200)
            .enable_safe_overflow(false)
            .open_or_create()
            .unwrap();

        let subscriber = service
            .subscriber_builder()
            .buffer_size(200)
            .create()
            .unwrap();

        let mut counter = 0;
        let timeout = Duration::from_secs(5);
        let mut app_id_injector = re_log_encoding::CachingApplicationIdInjector::default();
        barrier_t2.wait();
        subscriber.update_connections().unwrap();
        barrier_t2.wait();
        loop {
            if let Some(start) = start_time_t2.get() {
                if start.elapsed() > timeout {
                    panic!("Benchmark-Timeout: {counter}/{AMMOUNT} Nachrichten");
                }
            }
            while let Some(sample) = subscriber.receive().unwrap() {
                let bytes = sample.payload();

                let transport_msg = re_protos::log_msg::v1alpha1::LogMsg::decode(bytes).unwrap();

                let msg = transport_msg
                    .to_application((&mut app_id_injector, None))
                    .unwrap();

                counter += 1;
                //println!("erhalten {counter}");
                if counter == AMMOUNT {
                    let elapsed = start_time_t2.get().unwrap().elapsed();

                    done_tx.send(()).unwrap();

                    return elapsed;
                }
            }
        }
    });

    let duration = t2.join().unwrap();
    t1.join().unwrap();

    duration
}
fn run_benchmark_3_small(runs: u32) {
    let mut durations: Vec<Duration> = Vec::with_capacity(runs as usize);

    for _ in 0..runs {
        durations.push(benchmark_3_small());
    }

    durations.sort();

    let sum: Duration = durations.iter().sum();
    let average = sum / runs;

    let mid = durations.len() / 2;

    let median = if durations.len() % 2 == 0 {
        (durations[mid - 1] + durations[mid]) / 2
    } else {
        durations[mid]
    };

    println!(
        "Benchmark 3 | Runs: {} | Durchschnitt: {:.3} ms | Median: {:.3} ms",
        runs,
        average.as_secs_f64() * 1000.0,
        median.as_secs_f64() * 1000.0
    );
}

fn benchmark_1_big() -> Duration {
    let barrier = Arc::new(Barrier::new(2));
    let start_time = Arc::new(OnceLock::<Instant>::new());
    let barrier_t1 = Arc::clone(&barrier);
    let start_time_t1 = Arc::clone(&start_time);
    let barrier_t2 = Arc::clone(&barrier);
    let start_time_t2 = Arc::clone(&start_time);
    let (done_tx, done_rx) = std::sync::mpsc::sync_channel::<()>(1);

    let t1 = std::thread::spawn(move || {
        let node = NodeBuilder::new()
            .create::<iceoryx2::service::ipc_threadsafe::Service>()
            .unwrap();

        let service = node
            .service_builder(&"benchmark_1".try_into().unwrap())
            .publish_subscribe::<[u8]>()
            .subscriber_max_buffer_size(200)
            .enable_safe_overflow(false)
            .open_or_create()
            .unwrap();

        let publisher = service
            .publisher_builder()
            .initial_max_slice_len(4 * 1024 * 1024)
            .create()
            .unwrap();

        let log_msgs = large_log_msg_vector_builder(AMMOUNT);
        barrier_t1.wait();
        publisher.update_connections().unwrap();
        barrier_t1.wait();

        start_time_t1.set(Instant::now()).unwrap();

        //--------------------------
        for log_msg in log_msgs {
            let mut encoder = re_log_encoding::Encoder::local().unwrap();

            encoder.append(&log_msg).unwrap();
            encoder.finish().unwrap();

            let bytes = encoder.into_inner().unwrap();

            let sample = publisher.loan_slice_uninit(bytes.len()).unwrap();

            let sample = sample.write_from_slice(&bytes);

            sample.send().unwrap();
            //println!("versendet t1");
        }
        done_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("Subscriber hat nicht rechtzeitig bestätigt");
    });
    let t2 = std::thread::spawn(move || -> Duration {
        let node = NodeBuilder::new()
            .create::<iceoryx2::service::ipc_threadsafe::Service>()
            .unwrap();

        let service = node
            .service_builder(&"benchmark_1".try_into().unwrap())
            .publish_subscribe::<[u8]>()
            .subscriber_max_buffer_size(200)
            .enable_safe_overflow(false)
            .open_or_create()
            .unwrap();

        let subscriber = service
            .subscriber_builder()
            .buffer_size(200)
            .create()
            .unwrap();
        let mut counter = 0;
        let timeout = Duration::from_secs(5);
        barrier_t2.wait();
        subscriber.update_connections().unwrap();
        barrier_t2.wait();
        loop {
            if let Some(start) = start_time_t2.get() {
                if start.elapsed() > timeout {
                    panic!("Benchmark-Timeout: {counter}/{AMMOUNT} Nachrichten");
                }
            }
            while let Some(sample) = subscriber.receive().unwrap() {
                let bytes = sample.payload();
                let cursor = std::io::Cursor::new(bytes);
                let reader = std::io::BufReader::new(cursor);
                let decoder = re_log_encoding::DecoderApp::decode_eager(reader).unwrap();
                for msg in decoder {
                    let msg = msg.unwrap();
                    counter += 1;
                    //println!("erhalten {counter}");
                }
                if counter == AMMOUNT {
                    let elapsed = start_time_t2.get().unwrap().elapsed();

                    done_tx.send(()).unwrap();

                    return elapsed;
                }
            }
        }
    });

    let duration = t2.join().unwrap();
    t1.join().unwrap();

    duration
}
fn run_benchmark_1_big(runs: u32) {
    let mut durations: Vec<Duration> = Vec::with_capacity(runs as usize);

    for _ in 0..runs {
        durations.push(benchmark_1_big());
    }

    durations.sort();

    let sum: Duration = durations.iter().sum();
    let average = sum / runs;

    let mid = durations.len() / 2;

    let median = if durations.len() % 2 == 0 {
        (durations[mid - 1] + durations[mid]) / 2
    } else {
        durations[mid]
    };

    println!(
        "Benchmark 1 | Runs: {} | Durchschnitt: {:.3} ms | Median: {:.3} ms",
        runs,
        average.as_secs_f64() * 1000.0,
        median.as_secs_f64() * 1000.0
    );
}
fn benchmark_2_big() -> Duration {
    let barrier = Arc::new(Barrier::new(2));
    let start_time = Arc::new(OnceLock::<Instant>::new());
    let barrier_t1 = Arc::clone(&barrier);
    let start_time_t1 = Arc::clone(&start_time);
    let barrier_t2 = Arc::clone(&barrier);
    let start_time_t2 = Arc::clone(&start_time);
    let (done_tx, done_rx) = std::sync::mpsc::sync_channel::<()>(1);

    let t1 = std::thread::spawn(move || {
        let node = NodeBuilder::new()
            .create::<iceoryx2::service::ipc_threadsafe::Service>()
            .unwrap();

        let service = node
            .service_builder(&"benchmark_2".try_into().unwrap())
            .publish_subscribe::<[u8]>()
            .subscriber_max_buffer_size(200)
            .enable_safe_overflow(false)
            .open_or_create()
            .unwrap();

        let publisher = service
            .publisher_builder()
            .initial_max_slice_len(4 * 1024 * 1024)
            .create()
            .unwrap();

        let log_msgs = large_log_msg_vector_builder(AMMOUNT);
        barrier_t1.wait();
        publisher.update_connections().unwrap();
        barrier_t1.wait();
        start_time_t1.set(Instant::now()).unwrap();

        //--------------------------
        for log_msg in log_msgs {
            let transport_msg = log_msg.to_transport(Compression::LZ4).unwrap();
            let protobuf_msg: re_protos::log_msg::v1alpha1::LogMsg = transport_msg.into();
            let bytes: Vec<u8> = protobuf_msg.encode_to_vec();

            let sample = publisher.loan_slice_uninit(bytes.len()).unwrap();

            let sample = sample.write_from_slice(&bytes);

            sample.send().unwrap();
            //println!("versendet t3");
        }
        done_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("Subscriber hat nicht rechtzeitig bestätigt");
    });

    let t2 = std::thread::spawn(move || -> Duration {
        let node = NodeBuilder::new()
            .create::<iceoryx2::service::ipc_threadsafe::Service>()
            .unwrap();

        let service = node
            .service_builder(&"benchmark_2".try_into().unwrap())
            .publish_subscribe::<[u8]>()
            .subscriber_max_buffer_size(200)
            .enable_safe_overflow(false)
            .open_or_create()
            .unwrap();

        let subscriber = service
            .subscriber_builder()
            .buffer_size(200)
            .create()
            .unwrap();

        let mut counter = 0;
        let timeout = Duration::from_secs(5);
        let mut app_id_injector = re_log_encoding::CachingApplicationIdInjector::default();
        barrier_t2.wait();
        subscriber.update_connections().unwrap();
        barrier_t2.wait();
        loop {
            if let Some(start) = start_time_t2.get() {
                if start.elapsed() > timeout {
                    panic!("Benchmark-Timeout: {counter}/{AMMOUNT} Nachrichten");
                }
            }
            while let Some(sample) = subscriber.receive().unwrap() {
                let bytes = sample.payload();

                let transport_msg = re_protos::log_msg::v1alpha1::LogMsg::decode(bytes).unwrap();

                let msg = transport_msg
                    .to_application((&mut app_id_injector, None))
                    .unwrap();

                counter += 1;
                //println!("erhalten {counter}");
                if counter == AMMOUNT {
                    let elapsed = start_time_t2.get().unwrap().elapsed();

                    done_tx.send(()).unwrap();

                    return elapsed;
                }
            }
        }
    });

    let duration = t2.join().unwrap();
    t1.join().unwrap();

    duration
}
fn run_benchmark_2_big(runs: u32) {
    let mut durations: Vec<Duration> = Vec::with_capacity(runs as usize);

    for _ in 0..runs {
        durations.push(benchmark_2_big());
    }

    durations.sort();

    let sum: Duration = durations.iter().sum();
    let average = sum / runs;

    let mid = durations.len() / 2;

    let median = if durations.len() % 2 == 0 {
        (durations[mid - 1] + durations[mid]) / 2
    } else {
        durations[mid]
    };

    println!(
        "Benchmark 2 | Runs: {} | Durchschnitt: {:.3} ms | Median: {:.3} ms",
        runs,
        average.as_secs_f64() * 1000.0,
        median.as_secs_f64() * 1000.0
    );
}
fn benchmark_3_big() -> Duration {
    let barrier = Arc::new(Barrier::new(2));
    let start_time = Arc::new(OnceLock::<Instant>::new());
    let barrier_t1 = Arc::clone(&barrier);
    let start_time_t1 = Arc::clone(&start_time);
    let barrier_t2 = Arc::clone(&barrier);
    let start_time_t2 = Arc::clone(&start_time);
    let (done_tx, done_rx) = std::sync::mpsc::sync_channel::<()>(1);

    let t1 = std::thread::spawn(move || {
        let node = NodeBuilder::new()
            .create::<iceoryx2::service::ipc_threadsafe::Service>()
            .unwrap();

        let service = node
            .service_builder(&"benchmark_3".try_into().unwrap())
            .publish_subscribe::<[u8]>()
            .subscriber_max_buffer_size(200)
            .enable_safe_overflow(false)
            .open_or_create()
            .unwrap();

        let publisher = service
            .publisher_builder()
            .initial_max_slice_len(4 * 1024 * 1024)
            .create()
            .unwrap();

        let log_msgs = large_log_msg_vector_builder(AMMOUNT);
        barrier_t1.wait();
        publisher.update_connections().unwrap();
        barrier_t1.wait();
        start_time_t1.set(Instant::now()).unwrap();

        for log_msg in log_msgs {
            let transport_msg = log_msg.to_transport(Compression::LZ4).unwrap();
            let protobuf_msg: re_protos::log_msg::v1alpha1::LogMsg = transport_msg.into();
            let encoded_len = protobuf_msg.encoded_len();

            let mut sample = publisher.loan_slice(encoded_len).unwrap();

            {
                let mut buffer = sample.payload_mut();
                protobuf_msg.encode(&mut buffer).unwrap();
            }

            sample.send().unwrap();
            //println!("versendet t5");
        }
        done_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("Subscriber hat nicht rechtzeitig bestätigt");
    });

    let t2 = std::thread::spawn(move || -> Duration {
        let node = NodeBuilder::new()
            .create::<iceoryx2::service::ipc_threadsafe::Service>()
            .unwrap();

        let service = node
            .service_builder(&"benchmark_3".try_into().unwrap())
            .publish_subscribe::<[u8]>()
            .subscriber_max_buffer_size(200)
            .enable_safe_overflow(false)
            .open_or_create()
            .unwrap();

        let subscriber = service
            .subscriber_builder()
            .buffer_size(200)
            .create()
            .unwrap();

        let mut counter = 0;
        let timeout = Duration::from_secs(5);
        let mut app_id_injector = re_log_encoding::CachingApplicationIdInjector::default();
        barrier_t2.wait();
        subscriber.update_connections().unwrap();
        barrier_t2.wait();
        loop {
            if let Some(start) = start_time_t2.get() {
                if start.elapsed() > timeout {
                    panic!("Benchmark-Timeout: {counter}/{AMMOUNT} Nachrichten");
                }
            }
            while let Some(sample) = subscriber.receive().unwrap() {
                let bytes = sample.payload();

                let transport_msg = re_protos::log_msg::v1alpha1::LogMsg::decode(bytes).unwrap();

                let msg = transport_msg
                    .to_application((&mut app_id_injector, None))
                    .unwrap();

                counter += 1;
                //println!("erhalten {counter}");
                if counter == AMMOUNT {
                    let elapsed = start_time_t2.get().unwrap().elapsed();

                    done_tx.send(()).unwrap();

                    return elapsed;
                }
            }
        }
    });

    let duration = t2.join().unwrap();
    t1.join().unwrap();

    duration
}
fn run_benchmark_3_big(runs: u32) {
    let mut durations: Vec<Duration> = Vec::with_capacity(runs as usize);

    for _ in 0..runs {
        durations.push(benchmark_3_big());
    }

    durations.sort();

    let sum: Duration = durations.iter().sum();
    let average = sum / runs;

    let mid = durations.len() / 2;

    let median = if durations.len() % 2 == 0 {
        (durations[mid - 1] + durations[mid]) / 2
    } else {
        durations[mid]
    };

    println!(
        "Benchmark 3 | Runs: {} | Durchschnitt: {:.3} ms | Median: {:.3} ms",
        runs,
        average.as_secs_f64() * 1000.0,
        median.as_secs_f64() * 1000.0
    );
}

fn benchmark_1_nested() -> Duration {
    let barrier = Arc::new(Barrier::new(2));
    let start_time = Arc::new(OnceLock::<Instant>::new());
    let barrier_t1 = Arc::clone(&barrier);
    let start_time_t1 = Arc::clone(&start_time);
    let barrier_t2 = Arc::clone(&barrier);
    let start_time_t2 = Arc::clone(&start_time);
    let (done_tx, done_rx) = std::sync::mpsc::sync_channel::<()>(1);

    let t1 = std::thread::spawn(move || {
        let node = NodeBuilder::new()
            .create::<iceoryx2::service::ipc_threadsafe::Service>()
            .unwrap();

        let service = node
            .service_builder(&"benchmark_1".try_into().unwrap())
            .publish_subscribe::<[u8]>()
            .subscriber_max_buffer_size(200)
            .enable_safe_overflow(false)
            .open_or_create()
            .unwrap();

        let publisher = service
            .publisher_builder()
            .initial_max_slice_len(4 * 1024 * 1024)
            .create()
            .unwrap();

        let log_msgs = nested_log_msg_vector_builder(AMMOUNT);
        barrier_t1.wait();
        publisher.update_connections().unwrap();
        barrier_t1.wait();

        start_time_t1.set(Instant::now()).unwrap();

        //--------------------------
        for log_msg in log_msgs {
            let mut encoder = re_log_encoding::Encoder::local().unwrap();

            encoder.append(&log_msg).unwrap();
            encoder.finish().unwrap();

            let bytes = encoder.into_inner().unwrap();

            let sample = publisher.loan_slice_uninit(bytes.len()).unwrap();

            let sample = sample.write_from_slice(&bytes);

            sample.send().unwrap();
            //println!("versendet t1");
        }
        done_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("Subscriber hat nicht rechtzeitig bestätigt");
    });
    let t2 = std::thread::spawn(move || -> Duration {
        let node = NodeBuilder::new()
            .create::<iceoryx2::service::ipc_threadsafe::Service>()
            .unwrap();

        let service = node
            .service_builder(&"benchmark_1".try_into().unwrap())
            .publish_subscribe::<[u8]>()
            .subscriber_max_buffer_size(200)
            .enable_safe_overflow(false)
            .open_or_create()
            .unwrap();

        let subscriber = service
            .subscriber_builder()
            .buffer_size(200)
            .create()
            .unwrap();
        let mut counter = 0;
        let timeout = Duration::from_secs(5);
        barrier_t2.wait();
        subscriber.update_connections().unwrap();
        barrier_t2.wait();
        loop {
            if let Some(start) = start_time_t2.get() {
                if start.elapsed() > timeout {
                    panic!("Benchmark-Timeout: {counter}/{AMMOUNT} Nachrichten");
                }
            }
            while let Some(sample) = subscriber.receive().unwrap() {
                let bytes = sample.payload();
                let cursor = std::io::Cursor::new(bytes);
                let reader = std::io::BufReader::new(cursor);
                let decoder = re_log_encoding::DecoderApp::decode_eager(reader).unwrap();
                for msg in decoder {
                    let msg = msg.unwrap();
                    counter += 1;
                    //println!("erhalten {counter}");
                }
                if counter == AMMOUNT {
                    let elapsed = start_time_t2.get().unwrap().elapsed();

                    done_tx.send(()).unwrap();

                    return elapsed;
                }
            }
        }
    });

    let duration = t2.join().unwrap();
    t1.join().unwrap();

    duration
}
fn run_benchmark_1_nested(runs: u32) {
    let mut durations: Vec<Duration> = Vec::with_capacity(runs as usize);

    for _ in 0..runs {
        durations.push(benchmark_1_nested());
    }

    durations.sort();

    let sum: Duration = durations.iter().sum();
    let average = sum / runs;

    let mid = durations.len() / 2;

    let median = if durations.len() % 2 == 0 {
        (durations[mid - 1] + durations[mid]) / 2
    } else {
        durations[mid]
    };

    println!(
        "Benchmark 1 | Runs: {} | Durchschnitt: {:.3} ms | Median: {:.3} ms",
        runs,
        average.as_secs_f64() * 1000.0,
        median.as_secs_f64() * 1000.0
    );
}
fn benchmark_2_nested() -> Duration {
    let barrier = Arc::new(Barrier::new(2));
    let start_time = Arc::new(OnceLock::<Instant>::new());
    let barrier_t1 = Arc::clone(&barrier);
    let start_time_t1 = Arc::clone(&start_time);
    let barrier_t2 = Arc::clone(&barrier);
    let start_time_t2 = Arc::clone(&start_time);
    let (done_tx, done_rx) = std::sync::mpsc::sync_channel::<()>(1);

    let t1 = std::thread::spawn(move || {
        let node = NodeBuilder::new()
            .create::<iceoryx2::service::ipc_threadsafe::Service>()
            .unwrap();

        let service = node
            .service_builder(&"benchmark_2".try_into().unwrap())
            .publish_subscribe::<[u8]>()
            .subscriber_max_buffer_size(200)
            .enable_safe_overflow(false)
            .open_or_create()
            .unwrap();

        let publisher = service
            .publisher_builder()
            .initial_max_slice_len(4 * 1024 * 1024)
            .create()
            .unwrap();

        let log_msgs = nested_log_msg_vector_builder(AMMOUNT);
        barrier_t1.wait();
        publisher.update_connections().unwrap();
        barrier_t1.wait();
        start_time_t1.set(Instant::now()).unwrap();

        //--------------------------
        for log_msg in log_msgs {
            let transport_msg = log_msg.to_transport(Compression::LZ4).unwrap();
            let protobuf_msg: re_protos::log_msg::v1alpha1::LogMsg = transport_msg.into();
            let bytes: Vec<u8> = protobuf_msg.encode_to_vec();

            let sample = publisher.loan_slice_uninit(bytes.len()).unwrap();

            let sample = sample.write_from_slice(&bytes);

            sample.send().unwrap();
            //println!("versendet t3");
        }
        done_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("Subscriber hat nicht rechtzeitig bestätigt");
    });

    let t2 = std::thread::spawn(move || -> Duration {
        let node = NodeBuilder::new()
            .create::<iceoryx2::service::ipc_threadsafe::Service>()
            .unwrap();

        let service = node
            .service_builder(&"benchmark_2".try_into().unwrap())
            .publish_subscribe::<[u8]>()
            .subscriber_max_buffer_size(200)
            .enable_safe_overflow(false)
            .open_or_create()
            .unwrap();

        let subscriber = service
            .subscriber_builder()
            .buffer_size(200)
            .create()
            .unwrap();

        let mut counter = 0;
        let timeout = Duration::from_secs(5);
        let mut app_id_injector = re_log_encoding::CachingApplicationIdInjector::default();
        barrier_t2.wait();
        subscriber.update_connections().unwrap();
        barrier_t2.wait();
        loop {
            if let Some(start) = start_time_t2.get() {
                if start.elapsed() > timeout {
                    panic!("Benchmark-Timeout: {counter}/{AMMOUNT} Nachrichten");
                }
            }
            while let Some(sample) = subscriber.receive().unwrap() {
                let bytes = sample.payload();

                let transport_msg = re_protos::log_msg::v1alpha1::LogMsg::decode(bytes).unwrap();

                let msg = transport_msg
                    .to_application((&mut app_id_injector, None))
                    .unwrap();

                counter += 1;
                //println!("erhalten {counter}");
                if counter == AMMOUNT {
                    let elapsed = start_time_t2.get().unwrap().elapsed();

                    done_tx.send(()).unwrap();

                    return elapsed;
                }
            }
        }
    });

    let duration = t2.join().unwrap();
    t1.join().unwrap();

    duration
}
fn run_benchmark_2_nested(runs: u32) {
    let mut durations: Vec<Duration> = Vec::with_capacity(runs as usize);

    for _ in 0..runs {
        durations.push(benchmark_2_nested());
    }

    durations.sort();

    let sum: Duration = durations.iter().sum();
    let average = sum / runs;

    let mid = durations.len() / 2;

    let median = if durations.len() % 2 == 0 {
        (durations[mid - 1] + durations[mid]) / 2
    } else {
        durations[mid]
    };

    println!(
        "Benchmark 2 | Runs: {} | Durchschnitt: {:.3} ms | Median: {:.3} ms",
        runs,
        average.as_secs_f64() * 1000.0,
        median.as_secs_f64() * 1000.0
    );
}
fn benchmark_3_nested() -> Duration {
    let barrier = Arc::new(Barrier::new(2));
    let start_time = Arc::new(OnceLock::<Instant>::new());
    let barrier_t1 = Arc::clone(&barrier);
    let start_time_t1 = Arc::clone(&start_time);
    let barrier_t2 = Arc::clone(&barrier);
    let start_time_t2 = Arc::clone(&start_time);
    let (done_tx, done_rx) = std::sync::mpsc::sync_channel::<()>(1);

    let t1 = std::thread::spawn(move || {
        let node = NodeBuilder::new()
            .create::<iceoryx2::service::ipc_threadsafe::Service>()
            .unwrap();

        let service = node
            .service_builder(&"benchmark_3".try_into().unwrap())
            .publish_subscribe::<[u8]>()
            .subscriber_max_buffer_size(200)
            .enable_safe_overflow(false)
            .open_or_create()
            .unwrap();

        let publisher = service
            .publisher_builder()
            .initial_max_slice_len(4 * 1024 * 1024)
            .create()
            .unwrap();

        let log_msgs = nested_log_msg_vector_builder(AMMOUNT);
        barrier_t1.wait();
        publisher.update_connections().unwrap();
        barrier_t1.wait();
        start_time_t1.set(Instant::now()).unwrap();

        for log_msg in log_msgs {
            let transport_msg = log_msg.to_transport(Compression::LZ4).unwrap();
            let protobuf_msg: re_protos::log_msg::v1alpha1::LogMsg = transport_msg.into();
            let encoded_len = protobuf_msg.encoded_len();

            let mut sample = publisher.loan_slice(encoded_len).unwrap();

            {
                let mut buffer = sample.payload_mut();
                protobuf_msg.encode(&mut buffer).unwrap();
            }

            sample.send().unwrap();
            //println!("versendet t5");
        }
        done_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("Subscriber hat nicht rechtzeitig bestätigt");
    });

    let t2 = std::thread::spawn(move || -> Duration {
        let node = NodeBuilder::new()
            .create::<iceoryx2::service::ipc_threadsafe::Service>()
            .unwrap();

        let service = node
            .service_builder(&"benchmark_3".try_into().unwrap())
            .publish_subscribe::<[u8]>()
            .subscriber_max_buffer_size(200)
            .enable_safe_overflow(false)
            .open_or_create()
            .unwrap();

        let subscriber = service
            .subscriber_builder()
            .buffer_size(200)
            .create()
            .unwrap();

        let mut counter = 0;
        let timeout = Duration::from_secs(5);
        let mut app_id_injector = re_log_encoding::CachingApplicationIdInjector::default();
        barrier_t2.wait();
        subscriber.update_connections().unwrap();
        barrier_t2.wait();
        loop {
            if let Some(start) = start_time_t2.get() {
                if start.elapsed() > timeout {
                    panic!("Benchmark-Timeout: {counter}/{AMMOUNT} Nachrichten");
                }
            }
            while let Some(sample) = subscriber.receive().unwrap() {
                let bytes = sample.payload();

                let transport_msg = re_protos::log_msg::v1alpha1::LogMsg::decode(bytes).unwrap();

                let msg = transport_msg
                    .to_application((&mut app_id_injector, None))
                    .unwrap();

                counter += 1;
                //println!("erhalten {counter}");
                if counter == AMMOUNT {
                    let elapsed = start_time_t2.get().unwrap().elapsed();

                    done_tx.send(()).unwrap();

                    return elapsed;
                }
            }
        }
    });

    let duration = t2.join().unwrap();
    t1.join().unwrap();

    duration
}
fn run_benchmark_3_nested(runs: u32) {
    let mut durations: Vec<Duration> = Vec::with_capacity(runs as usize);

    for _ in 0..runs {
        durations.push(benchmark_3_nested());
    }

    durations.sort();

    let sum: Duration = durations.iter().sum();
    let average = sum / runs;

    let mid = durations.len() / 2;

    let median = if durations.len() % 2 == 0 {
        (durations[mid - 1] + durations[mid]) / 2
    } else {
        durations[mid]
    };

    println!(
        "Benchmark 3 | Runs: {} | Durchschnitt: {:.3} ms | Median: {:.3} ms",
        runs,
        average.as_secs_f64() * 1000.0,
        median.as_secs_f64() * 1000.0
    );
}

fn benchmark_grpc_small() -> Duration {
    // -------------------------------------------------------
    // 1. Rerun gRPC-Server starten
    // -------------------------------------------------------

    // Port 0: Betriebssystem wählt einen freien Port.
    let listener = ServerListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();

    let addr = listener.local_addr();

    // Server später kontrolliert herunterfahren.
    let (stop_signal, shutdown) = re_grpc_server::shutdown::shutdown();

    let server_thread = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        let options = ServerOptions {
            memory_limit: re_grpc_server::MemoryLimit::UNLIMITED,
            ..Default::default()
        };

        runtime
            .block_on(re_grpc_server::serve(listener, options, shutdown))
            .unwrap();
    });

    // -------------------------------------------------------
    // 2. Synchronisierung vorbereiten
    // -------------------------------------------------------

    let barrier = Arc::new(Barrier::new(2));
    let start_time = Arc::new(OnceLock::<Instant>::new());

    let barrier_sender = Arc::clone(&barrier);
    let barrier_receiver = Arc::clone(&barrier);

    let start_sender = Arc::clone(&start_time);
    let start_receiver = Arc::clone(&start_time);

    // Bestätigung: Empfänger hat alle Nachrichten decodiert.
    let (done_tx, done_rx) = mpsc::sync_channel::<()>(1);

    // -------------------------------------------------------
    // 3. SENDER
    // -------------------------------------------------------

    let sender = std::thread::spawn(move || {
        // Testdaten vor der Messung erzeugen.
        let log_msgs = log_msg_vector_builder(AMMOUNT);

        // Verbindung zum lokalen Rerun-Proxy.
        let uri: re_uri::ProxyUri = format!("rerun+http://{addr}/proxy").parse().unwrap();

        // Originalen Rerun gRPC-Client verwenden.
        let client = Client::new(uri, Options::default());

        // Warten, bis die gRPC-Verbindung hergestellt ist.
        // Das passiert außerhalb der Zeitmessung.
        let connection_start = Instant::now();

        loop {
            match client.status() {
                ClientConnectionState::Connected => break,

                ClientConnectionState::Disconnected(error) => {
                    panic!("gRPC-Verbindung getrennt: {error:?}");
                }

                ClientConnectionState::Connecting { .. } => {
                    assert!(
                        connection_start.elapsed() < Duration::from_secs(10),
                        "Timeout beim Verbindungsaufbau"
                    );

                    std::thread::sleep(Duration::from_millis(1));
                }
            }
        }

        // Warten, bis auch der Receiver bereit ist.
        barrier_sender.wait();

        // ==========================================
        // START DER ZEITMESSUNG
        // ==========================================

        start_sender.set(Instant::now()).unwrap();

        for log_msg in log_msgs {
            // Application LogMsg an den Rerun gRPC-Client
            // übergeben.
            //
            // Der Client führt intern aus:
            // LogMsg -> Arrow IPC -> LZ4 -> Protobuf -> gRPC
            client.send_blocking(log_msg);
        }

        // Client am Leben halten, bis der Receiver fertig ist.
        done_rx
            .recv_timeout(Duration::from_secs(30))
            .expect("Empfänger hat nicht rechtzeitig bestätigt");
    });

    // -------------------------------------------------------
    // 4. EMPFÄNGER
    // -------------------------------------------------------

    let receiver = std::thread::spawn(move || -> Duration {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        runtime.block_on(async move {
            // Direkte Verbindung zum Rerun gRPC-Server.
            let endpoint =
                tonic::transport::Endpoint::from_shared(format!("http://{addr}")).unwrap();

            // Verbindung aufbauen, bevor die Messung beginnt.
            let channel = tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    match endpoint.connect().await {
                        Ok(channel) => break channel,

                        Err(_) => {
                            tokio::time::sleep(Duration::from_millis(5)).await;
                        }
                    }
                }
            })
            .await
            .expect("Timeout beim gRPC-Verbindungsaufbau");

            // Reruns MessageProxyService verwenden.
            let mut client =
                re_protos::sdk_comms::v1alpha1::
                    message_proxy_service_client::
                    MessageProxyServiceClient::new(channel)
                    .max_decoding_message_size(
                        re_grpc_client::MAX_DECODING_MESSAGE_SIZE
                    );

            // Empfangsstream öffnen.
            let mut stream = client
                .read_messages(re_protos::sdk_comms::v1alpha1::ReadMessagesRequest {})
                .await
                .unwrap()
                .into_inner();

            let mut counter = 0_u32;

            let mut app_id_injector = re_log_encoding::CachingApplicationIdInjector::default();

            // Receiver ist verbunden und der Stream ist geöffnet.
            barrier_receiver.wait();

            // ==========================================
            // EMPFANG UND DECODIERUNG
            // ==========================================

            loop {
                // Nächste Nachricht über gRPC empfangen.
                let response = tokio::time::timeout(Duration::from_secs(30), stream.message())
                    .await
                    .expect("Timeout beim Empfangen")
                    .expect("gRPC-Empfangsfehler")
                    .expect("gRPC-Stream wurde vorzeitig geschlossen");

                // Protobuf LogMsg aus der Antwort entnehmen.
                let transport_msg = response.log_msg.expect("Leere gRPC LogMsg");

                // Transport LogMsg -> Application LogMsg.
                // Enthält auch Arrow IPC und LZ4 Decoding.
                let _log_msg = transport_msg
                    .to_application((&mut app_id_injector, None))
                    .unwrap();

                counter += 1;

                if counter == AMMOUNT {
                    // ==========================================
                    // STOP DER ZEITMESSUNG
                    // ==========================================

                    let elapsed = start_receiver.get().unwrap().elapsed();

                    // Sender darf jetzt beendet werden.
                    done_tx.send(()).unwrap();

                    return elapsed;
                }
            }
        })
    });

    // -------------------------------------------------------
    // 5. Threads beenden und Duration zurückgeben
    // -------------------------------------------------------

    let duration = receiver.join().unwrap();

    sender.join().unwrap();

    // gRPC-Server herunterfahren.
    stop_signal.stop();
    server_thread.join().unwrap();

    duration
}
fn run_benchmark_grpc_small(runs: u32) {
    let mut durations: Vec<Duration> = Vec::with_capacity(runs as usize);

    for _ in 0..runs {
        durations.push(benchmark_grpc_small());
    }

    durations.sort();

    let sum: Duration = durations.iter().sum();
    let average = sum / runs;

    let mid = durations.len() / 2;

    let median = if durations.len() % 2 == 0 {
        (durations[mid - 1] + durations[mid]) / 2
    } else {
        durations[mid]
    };

    println!(
        "gRPC | Runs: {runs} | Durchschnitt: {:.3} ms | Median: {:.3} ms",
        average.as_secs_f64() * 1000.0,
        median.as_secs_f64() * 1000.0
    );
}
fn benchmark_grpc_big() -> Duration {
    // -------------------------------------------------------
    // 1. Rerun gRPC-Server starten
    // -------------------------------------------------------

    // Port 0: Betriebssystem wählt einen freien Port.
    let listener = ServerListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();

    let addr = listener.local_addr();

    // Server später kontrolliert herunterfahren.
    let (stop_signal, shutdown) = re_grpc_server::shutdown::shutdown();

    let server_thread = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        let options = ServerOptions {
            memory_limit: re_grpc_server::MemoryLimit::UNLIMITED,
            ..Default::default()
        };

        runtime
            .block_on(re_grpc_server::serve(listener, options, shutdown))
            .unwrap();
    });

    // -------------------------------------------------------
    // 2. Synchronisierung vorbereiten
    // -------------------------------------------------------

    let barrier = Arc::new(Barrier::new(2));
    let start_time = Arc::new(OnceLock::<Instant>::new());

    let barrier_sender = Arc::clone(&barrier);
    let barrier_receiver = Arc::clone(&barrier);

    let start_sender = Arc::clone(&start_time);
    let start_receiver = Arc::clone(&start_time);

    // Bestätigung: Empfänger hat alle Nachrichten decodiert.
    let (done_tx, done_rx) = mpsc::sync_channel::<()>(1);

    // -------------------------------------------------------
    // 3. SENDER
    // -------------------------------------------------------

    let sender = std::thread::spawn(move || {
        // Testdaten vor der Messung erzeugen.
        let log_msgs = large_log_msg_vector_builder(AMMOUNT);

        // Verbindung zum lokalen Rerun-Proxy.
        let uri: re_uri::ProxyUri = format!("rerun+http://{addr}/proxy").parse().unwrap();

        // Originalen Rerun gRPC-Client verwenden.
        let client = Client::new(uri, Options::default());

        // Warten, bis die gRPC-Verbindung hergestellt ist.
        // Das passiert außerhalb der Zeitmessung.
        let connection_start = Instant::now();

        loop {
            match client.status() {
                ClientConnectionState::Connected => break,

                ClientConnectionState::Disconnected(error) => {
                    panic!("gRPC-Verbindung getrennt: {error:?}");
                }

                ClientConnectionState::Connecting { .. } => {
                    assert!(
                        connection_start.elapsed() < Duration::from_secs(10),
                        "Timeout beim Verbindungsaufbau"
                    );

                    std::thread::sleep(Duration::from_millis(1));
                }
            }
        }

        // Warten, bis auch der Receiver bereit ist.
        barrier_sender.wait();

        // ==========================================
        // START DER ZEITMESSUNG
        // ==========================================

        start_sender.set(Instant::now()).unwrap();

        for log_msg in log_msgs {
            // Application LogMsg an den Rerun gRPC-Client
            // übergeben.
            //
            // Der Client führt intern aus:
            // LogMsg -> Arrow IPC -> LZ4 -> Protobuf -> gRPC
            client.send_blocking(log_msg);
        }

        // Client am Leben halten, bis der Receiver fertig ist.
        done_rx
            .recv_timeout(Duration::from_secs(30))
            .expect("Empfänger hat nicht rechtzeitig bestätigt");
    });

    // -------------------------------------------------------
    // 4. EMPFÄNGER
    // -------------------------------------------------------

    let receiver = std::thread::spawn(move || -> Duration {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        runtime.block_on(async move {
            // Direkte Verbindung zum Rerun gRPC-Server.
            let endpoint =
                tonic::transport::Endpoint::from_shared(format!("http://{addr}")).unwrap();

            // Verbindung aufbauen, bevor die Messung beginnt.
            let channel = tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    match endpoint.connect().await {
                        Ok(channel) => break channel,

                        Err(_) => {
                            tokio::time::sleep(Duration::from_millis(5)).await;
                        }
                    }
                }
            })
            .await
            .expect("Timeout beim gRPC-Verbindungsaufbau");

            // Reruns MessageProxyService verwenden.
            let mut client =
                re_protos::sdk_comms::v1alpha1::
                    message_proxy_service_client::
                    MessageProxyServiceClient::new(channel)
                    .max_decoding_message_size(
                        re_grpc_client::MAX_DECODING_MESSAGE_SIZE
                    );

            // Empfangsstream öffnen.
            let mut stream = client
                .read_messages(re_protos::sdk_comms::v1alpha1::ReadMessagesRequest {})
                .await
                .unwrap()
                .into_inner();

            let mut counter = 0_u32;

            let mut app_id_injector = re_log_encoding::CachingApplicationIdInjector::default();

            // Receiver ist verbunden und der Stream ist geöffnet.
            barrier_receiver.wait();

            // ==========================================
            // EMPFANG UND DECODIERUNG
            // ==========================================

            loop {
                // Nächste Nachricht über gRPC empfangen.
                let response = tokio::time::timeout(Duration::from_secs(30), stream.message())
                    .await
                    .expect("Timeout beim Empfangen")
                    .expect("gRPC-Empfangsfehler")
                    .expect("gRPC-Stream wurde vorzeitig geschlossen");

                // Protobuf LogMsg aus der Antwort entnehmen.
                let transport_msg = response.log_msg.expect("Leere gRPC LogMsg");

                // Transport LogMsg -> Application LogMsg.
                // Enthält auch Arrow IPC und LZ4 Decoding.
                let _log_msg = transport_msg
                    .to_application((&mut app_id_injector, None))
                    .unwrap();

                counter += 1;

                if counter == AMMOUNT {
                    // ==========================================
                    // STOP DER ZEITMESSUNG
                    // ==========================================

                    let elapsed = start_receiver.get().unwrap().elapsed();

                    // Sender darf jetzt beendet werden.
                    done_tx.send(()).unwrap();

                    return elapsed;
                }
            }
        })
    });

    // -------------------------------------------------------
    // 5. Threads beenden und Duration zurückgeben
    // -------------------------------------------------------

    let duration = receiver.join().unwrap();

    sender.join().unwrap();

    // gRPC-Server herunterfahren.
    stop_signal.stop();
    server_thread.join().unwrap();

    duration
}
fn run_benchmark_grpc_big(runs: u32) {
    let mut durations: Vec<Duration> = Vec::with_capacity(runs as usize);

    for _ in 0..runs {
        durations.push(benchmark_grpc_big());
    }

    durations.sort();

    let sum: Duration = durations.iter().sum();
    let average = sum / runs;

    let mid = durations.len() / 2;

    let median = if durations.len() % 2 == 0 {
        (durations[mid - 1] + durations[mid]) / 2
    } else {
        durations[mid]
    };

    println!(
        "gRPC | Runs: {runs} | Durchschnitt: {:.3} ms | Median: {:.3} ms",
        average.as_secs_f64() * 1000.0,
        median.as_secs_f64() * 1000.0
    );
}
fn benchmark_grpc_nested() -> Duration {
    // -------------------------------------------------------
    // 1. Rerun gRPC-Server starten
    // -------------------------------------------------------

    // Port 0: Betriebssystem wählt einen freien Port.
    let listener = ServerListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();

    let addr = listener.local_addr();

    // Server später kontrolliert herunterfahren.
    let (stop_signal, shutdown) = re_grpc_server::shutdown::shutdown();

    let server_thread = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        let options = ServerOptions {
            memory_limit: re_grpc_server::MemoryLimit::UNLIMITED,
            ..Default::default()
        };

        runtime
            .block_on(re_grpc_server::serve(listener, options, shutdown))
            .unwrap();
    });

    // -------------------------------------------------------
    // 2. Synchronisierung vorbereiten
    // -------------------------------------------------------

    let barrier = Arc::new(Barrier::new(2));
    let start_time = Arc::new(OnceLock::<Instant>::new());

    let barrier_sender = Arc::clone(&barrier);
    let barrier_receiver = Arc::clone(&barrier);

    let start_sender = Arc::clone(&start_time);
    let start_receiver = Arc::clone(&start_time);

    // Bestätigung: Empfänger hat alle Nachrichten decodiert.
    let (done_tx, done_rx) = mpsc::sync_channel::<()>(1);

    // -------------------------------------------------------
    // 3. SENDER
    // -------------------------------------------------------

    let sender = std::thread::spawn(move || {
        // Testdaten vor der Messung erzeugen.
        let log_msgs = nested_log_msg_vector_builder(AMMOUNT);

        // Verbindung zum lokalen Rerun-Proxy.
        let uri: re_uri::ProxyUri = format!("rerun+http://{addr}/proxy").parse().unwrap();

        // Originalen Rerun gRPC-Client verwenden.
        let client = Client::new(uri, Options::default());

        // Warten, bis die gRPC-Verbindung hergestellt ist.
        // Das passiert außerhalb der Zeitmessung.
        let connection_start = Instant::now();

        loop {
            match client.status() {
                ClientConnectionState::Connected => break,

                ClientConnectionState::Disconnected(error) => {
                    panic!("gRPC-Verbindung getrennt: {error:?}");
                }

                ClientConnectionState::Connecting { .. } => {
                    assert!(
                        connection_start.elapsed() < Duration::from_secs(10),
                        "Timeout beim Verbindungsaufbau"
                    );

                    std::thread::sleep(Duration::from_millis(1));
                }
            }
        }

        // Warten, bis auch der Receiver bereit ist.
        barrier_sender.wait();

        // ==========================================
        // START DER ZEITMESSUNG
        // ==========================================

        start_sender.set(Instant::now()).unwrap();

        for log_msg in log_msgs {
            // Application LogMsg an den Rerun gRPC-Client
            // übergeben.
            //
            // Der Client führt intern aus:
            // LogMsg -> Arrow IPC -> LZ4 -> Protobuf -> gRPC
            client.send_blocking(log_msg);
        }

        // Client am Leben halten, bis der Receiver fertig ist.
        done_rx
            .recv_timeout(Duration::from_secs(30))
            .expect("Empfänger hat nicht rechtzeitig bestätigt");
    });

    // -------------------------------------------------------
    // 4. EMPFÄNGER
    // -------------------------------------------------------

    let receiver = std::thread::spawn(move || -> Duration {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        runtime.block_on(async move {
            // Direkte Verbindung zum Rerun gRPC-Server.
            let endpoint =
                tonic::transport::Endpoint::from_shared(format!("http://{addr}")).unwrap();

            // Verbindung aufbauen, bevor die Messung beginnt.
            let channel = tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    match endpoint.connect().await {
                        Ok(channel) => break channel,

                        Err(_) => {
                            tokio::time::sleep(Duration::from_millis(5)).await;
                        }
                    }
                }
            })
            .await
            .expect("Timeout beim gRPC-Verbindungsaufbau");

            // Reruns MessageProxyService verwenden.
            let mut client =
                re_protos::sdk_comms::v1alpha1::
                    message_proxy_service_client::
                    MessageProxyServiceClient::new(channel)
                    .max_decoding_message_size(
                        re_grpc_client::MAX_DECODING_MESSAGE_SIZE
                    );

            // Empfangsstream öffnen.
            let mut stream = client
                .read_messages(re_protos::sdk_comms::v1alpha1::ReadMessagesRequest {})
                .await
                .unwrap()
                .into_inner();

            let mut counter = 0_u32;

            let mut app_id_injector = re_log_encoding::CachingApplicationIdInjector::default();

            // Receiver ist verbunden und der Stream ist geöffnet.
            barrier_receiver.wait();

            // ==========================================
            // EMPFANG UND DECODIERUNG
            // ==========================================

            loop {
                // Nächste Nachricht über gRPC empfangen.
                let response = tokio::time::timeout(Duration::from_secs(30), stream.message())
                    .await
                    .expect("Timeout beim Empfangen")
                    .expect("gRPC-Empfangsfehler")
                    .expect("gRPC-Stream wurde vorzeitig geschlossen");

                // Protobuf LogMsg aus der Antwort entnehmen.
                let transport_msg = response.log_msg.expect("Leere gRPC LogMsg");

                // Transport LogMsg -> Application LogMsg.
                // Enthält auch Arrow IPC und LZ4 Decoding.
                let _log_msg = transport_msg
                    .to_application((&mut app_id_injector, None))
                    .unwrap();

                counter += 1;

                if counter == AMMOUNT {
                    // ==========================================
                    // STOP DER ZEITMESSUNG
                    // ==========================================

                    let elapsed = start_receiver.get().unwrap().elapsed();

                    // Sender darf jetzt beendet werden.
                    done_tx.send(()).unwrap();

                    return elapsed;
                }
            }
        })
    });

    // -------------------------------------------------------
    // 5. Threads beenden und Duration zurückgeben
    // -------------------------------------------------------

    let duration = receiver.join().unwrap();

    sender.join().unwrap();

    // gRPC-Server herunterfahren.
    stop_signal.stop();
    server_thread.join().unwrap();

    duration
}

fn benchmark_4_small() -> Duration {
    let barrier = Arc::new(Barrier::new(2));
    let start_time = Arc::new(OnceLock::<Instant>::new());
    let barrier_t1 = Arc::clone(&barrier);
    let start_time_t1 = Arc::clone(&start_time);
    let barrier_t2 = Arc::clone(&barrier);
    let start_time_t2 = Arc::clone(&start_time);
    let (done_tx, done_rx) = std::sync::mpsc::sync_channel::<()>(1);

    let t1 = std::thread::spawn(move || {
        let node = NodeBuilder::new()
            .create::<iceoryx2::service::ipc_threadsafe::Service>()
            .unwrap();

        let service = node
            .service_builder(&"benchmark_4".try_into().unwrap())
            .publish_subscribe::<[u8]>()
            .subscriber_max_buffer_size(200)
            .enable_safe_overflow(false)
            .open_or_create()
            .unwrap();

        let publisher = service
            .publisher_builder()
            .initial_max_slice_len(4 * 1024 * 1024)
            .create()
            .unwrap();

        let log_msgs = log_msg_vector_builder(AMMOUNT);
        barrier_t1.wait();
        publisher.update_connections().unwrap();
        barrier_t1.wait();
        start_time_t1.set(Instant::now()).unwrap();

        for log_msg in log_msgs {
            let transport_msg = log_msg.to_transport(Compression::Off).unwrap();
            let protobuf_msg: re_protos::log_msg::v1alpha1::LogMsg = transport_msg.into();
            let encoded_len = protobuf_msg.encoded_len();

            let mut sample = publisher.loan_slice(encoded_len).unwrap();

            {
                let mut buffer = sample.payload_mut();
                protobuf_msg.encode(&mut buffer).unwrap();
            }

            sample.send().unwrap();
            //println!("versendet t5");
        }
        done_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("Subscriber hat nicht rechtzeitig bestätigt");
    });

    let t2 = std::thread::spawn(move || -> Duration {
        let node = NodeBuilder::new()
            .create::<iceoryx2::service::ipc_threadsafe::Service>()
            .unwrap();

        let service = node
            .service_builder(&"benchmark_4".try_into().unwrap())
            .publish_subscribe::<[u8]>()
            .subscriber_max_buffer_size(200)
            .enable_safe_overflow(false)
            .open_or_create()
            .unwrap();

        let subscriber = service
            .subscriber_builder()
            .buffer_size(200)
            .create()
            .unwrap();

        let mut counter = 0;
        let timeout = Duration::from_secs(5);
        let mut app_id_injector = re_log_encoding::CachingApplicationIdInjector::default();
        barrier_t2.wait();
        subscriber.update_connections().unwrap();
        barrier_t2.wait();
        loop {
            if let Some(start) = start_time_t2.get() {
                if start.elapsed() > timeout {
                    panic!("Benchmark-Timeout: {counter}/{AMMOUNT} Nachrichten");
                }
            }
            while let Some(sample) = subscriber.receive().unwrap() {
                let bytes = sample.payload();

                let transport_msg = re_protos::log_msg::v1alpha1::LogMsg::decode(bytes).unwrap();

                let msg = transport_msg
                    .to_application((&mut app_id_injector, None))
                    .unwrap();

                counter += 1;
                //println!("erhalten {counter}");
                if counter == AMMOUNT {
                    let elapsed = start_time_t2.get().unwrap().elapsed();

                    done_tx.send(()).unwrap();

                    return elapsed;
                }
            }
        }
    });

    let duration = t2.join().unwrap();
    t1.join().unwrap();

    duration
}
fn run_benchmark_4_small(runs: u32) {
    let mut durations: Vec<Duration> = Vec::with_capacity(runs as usize);

    for _ in 0..runs {
        durations.push(benchmark_4_small());
    }

    durations.sort();

    let sum: Duration = durations.iter().sum();
    let average = sum / runs;

    let mid = durations.len() / 2;

    let median = if durations.len() % 2 == 0 {
        (durations[mid - 1] + durations[mid]) / 2
    } else {
        durations[mid]
    };

    println!(
        "Benchmark 4 | Runs: {} | Durchschnitt: {:.3} ms | Median: {:.3} ms",
        runs,
        average.as_secs_f64() * 1000.0,
        median.as_secs_f64() * 1000.0
    );
}
fn benchmark_4_big() -> Duration {
    let barrier = Arc::new(Barrier::new(2));
    let start_time = Arc::new(OnceLock::<Instant>::new());
    let barrier_t1 = Arc::clone(&barrier);
    let start_time_t1 = Arc::clone(&start_time);
    let barrier_t2 = Arc::clone(&barrier);
    let start_time_t2 = Arc::clone(&start_time);
    let (done_tx, done_rx) = std::sync::mpsc::sync_channel::<()>(1);

    let t1 = std::thread::spawn(move || {
        let node = NodeBuilder::new()
            .create::<iceoryx2::service::ipc_threadsafe::Service>()
            .unwrap();

        let service = node
            .service_builder(&"benchmark_4".try_into().unwrap())
            .publish_subscribe::<[u8]>()
            .subscriber_max_buffer_size(200)
            .enable_safe_overflow(false)
            .open_or_create()
            .unwrap();

        let publisher = service
            .publisher_builder()
            .initial_max_slice_len(4 * 1024 * 1024)
            .create()
            .unwrap();

        let log_msgs = large_log_msg_vector_builder(AMMOUNT);
        barrier_t1.wait();
        publisher.update_connections().unwrap();
        barrier_t1.wait();
        start_time_t1.set(Instant::now()).unwrap();

        for log_msg in log_msgs {
            let transport_msg = log_msg.to_transport(Compression::Off).unwrap();
            let protobuf_msg: re_protos::log_msg::v1alpha1::LogMsg = transport_msg.into();
            let encoded_len = protobuf_msg.encoded_len();

            let mut sample = publisher.loan_slice(encoded_len).unwrap();

            {
                let mut buffer = sample.payload_mut();
                protobuf_msg.encode(&mut buffer).unwrap();
            }

            sample.send().unwrap();
            //println!("versendet t5");
        }
        done_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("Subscriber hat nicht rechtzeitig bestätigt");
    });

    let t2 = std::thread::spawn(move || -> Duration {
        let node = NodeBuilder::new()
            .create::<iceoryx2::service::ipc_threadsafe::Service>()
            .unwrap();

        let service = node
            .service_builder(&"benchmark_4".try_into().unwrap())
            .publish_subscribe::<[u8]>()
            .subscriber_max_buffer_size(200)
            .enable_safe_overflow(false)
            .open_or_create()
            .unwrap();

        let subscriber = service
            .subscriber_builder()
            .buffer_size(200)
            .create()
            .unwrap();

        let mut counter = 0;
        let timeout = Duration::from_secs(5);
        let mut app_id_injector = re_log_encoding::CachingApplicationIdInjector::default();
        barrier_t2.wait();
        subscriber.update_connections().unwrap();
        barrier_t2.wait();
        loop {
            if let Some(start) = start_time_t2.get() {
                if start.elapsed() > timeout {
                    panic!("Benchmark-Timeout: {counter}/{AMMOUNT} Nachrichten");
                }
            }
            while let Some(sample) = subscriber.receive().unwrap() {
                let bytes = sample.payload();

                let transport_msg = re_protos::log_msg::v1alpha1::LogMsg::decode(bytes).unwrap();

                let msg = transport_msg
                    .to_application((&mut app_id_injector, None))
                    .unwrap();

                counter += 1;
                //println!("erhalten {counter}");
                if counter == AMMOUNT {
                    let elapsed = start_time_t2.get().unwrap().elapsed();

                    done_tx.send(()).unwrap();

                    return elapsed;
                }
            }
        }
    });

    let duration = t2.join().unwrap();
    t1.join().unwrap();

    duration
}
fn run_benchmark_4_big(runs: u32) {
    let mut durations: Vec<Duration> = Vec::with_capacity(runs as usize);

    for _ in 0..runs {
        durations.push(benchmark_4_big());
    }

    durations.sort();

    let sum: Duration = durations.iter().sum();
    let average = sum / runs;

    let mid = durations.len() / 2;

    let median = if durations.len() % 2 == 0 {
        (durations[mid - 1] + durations[mid]) / 2
    } else {
        durations[mid]
    };

    println!(
        "Benchmark 4 | Runs: {} | Durchschnitt: {:.3} ms | Median: {:.3} ms",
        runs,
        average.as_secs_f64() * 1000.0,
        median.as_secs_f64() * 1000.0
    );
}
fn benchmark_4_nested() -> Duration {
    let barrier = Arc::new(Barrier::new(2));
    let start_time = Arc::new(OnceLock::<Instant>::new());
    let barrier_t1 = Arc::clone(&barrier);
    let start_time_t1 = Arc::clone(&start_time);
    let barrier_t2 = Arc::clone(&barrier);
    let start_time_t2 = Arc::clone(&start_time);
    let (done_tx, done_rx) = std::sync::mpsc::sync_channel::<()>(1);

    let t1 = std::thread::spawn(move || {
        let node = NodeBuilder::new()
            .create::<iceoryx2::service::ipc_threadsafe::Service>()
            .unwrap();

        let service = node
            .service_builder(&"benchmark_4".try_into().unwrap())
            .publish_subscribe::<[u8]>()
            .subscriber_max_buffer_size(200)
            .enable_safe_overflow(false)
            .open_or_create()
            .unwrap();

        let publisher = service
            .publisher_builder()
            .initial_max_slice_len(4 * 1024 * 1024)
            .create()
            .unwrap();

        let log_msgs = nested_log_msg_vector_builder(AMMOUNT);
        barrier_t1.wait();
        publisher.update_connections().unwrap();
        barrier_t1.wait();
        start_time_t1.set(Instant::now()).unwrap();

        for log_msg in log_msgs {
            let transport_msg = log_msg.to_transport(Compression::Off).unwrap();
            let protobuf_msg: re_protos::log_msg::v1alpha1::LogMsg = transport_msg.into();
            let encoded_len = protobuf_msg.encoded_len();

            let mut sample = publisher.loan_slice(encoded_len).unwrap();

            {
                let mut buffer = sample.payload_mut();
                protobuf_msg.encode(&mut buffer).unwrap();
            }

            sample.send().unwrap();
            //println!("versendet t5");
        }
        done_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("Subscriber hat nicht rechtzeitig bestätigt");
    });

    let t2 = std::thread::spawn(move || -> Duration {
        let node = NodeBuilder::new()
            .create::<iceoryx2::service::ipc_threadsafe::Service>()
            .unwrap();

        let service = node
            .service_builder(&"benchmark_4".try_into().unwrap())
            .publish_subscribe::<[u8]>()
            .subscriber_max_buffer_size(200)
            .enable_safe_overflow(false)
            .open_or_create()
            .unwrap();

        let subscriber = service
            .subscriber_builder()
            .buffer_size(200)
            .create()
            .unwrap();

        let mut counter = 0;
        let timeout = Duration::from_secs(5);
        let mut app_id_injector = re_log_encoding::CachingApplicationIdInjector::default();
        barrier_t2.wait();
        subscriber.update_connections().unwrap();
        barrier_t2.wait();
        loop {
            if let Some(start) = start_time_t2.get() {
                if start.elapsed() > timeout {
                    panic!("Benchmark-Timeout: {counter}/{AMMOUNT} Nachrichten");
                }
            }
            while let Some(sample) = subscriber.receive().unwrap() {
                let bytes = sample.payload();

                let transport_msg = re_protos::log_msg::v1alpha1::LogMsg::decode(bytes).unwrap();

                let msg = transport_msg
                    .to_application((&mut app_id_injector, None))
                    .unwrap();

                counter += 1;
                //println!("erhalten {counter}");
                if counter == AMMOUNT {
                    let elapsed = start_time_t2.get().unwrap().elapsed();

                    done_tx.send(()).unwrap();

                    return elapsed;
                }
            }
        }
    });

    let duration = t2.join().unwrap();
    t1.join().unwrap();

    duration
}
fn run_benchmark_4_nested(runs: u32) {
    let mut durations: Vec<Duration> = Vec::with_capacity(runs as usize);

    for _ in 0..runs {
        durations.push(benchmark_4_nested());
    }

    durations.sort();

    let sum: Duration = durations.iter().sum();
    let average = sum / runs;

    let mid = durations.len() / 2;

    let median = if durations.len() % 2 == 0 {
        (durations[mid - 1] + durations[mid]) / 2
    } else {
        durations[mid]
    };

    println!(
        "Benchmark 4 | Runs: {} | Durchschnitt: {:.3} ms | Median: {:.3} ms",
        runs,
        average.as_secs_f64() * 1000.0,
        median.as_secs_f64() * 1000.0
    );
}

fn benchmark_5_small() -> Duration {
    let barrier = Arc::new(Barrier::new(2));
    let start_time = Arc::new(OnceLock::<Instant>::new());
    let barrier_t1 = Arc::clone(&barrier);
    let start_time_t1 = Arc::clone(&start_time);
    let barrier_t2 = Arc::clone(&barrier);
    let start_time_t2 = Arc::clone(&start_time);
    let (done_tx, done_rx) = std::sync::mpsc::sync_channel::<()>(1);

    let t1 = std::thread::spawn(move || {
        let node = NodeBuilder::new()
            .create::<iceoryx2::service::ipc_threadsafe::Service>()
            .unwrap();

        let service = node
            .service_builder(&"benchmark_5".try_into().unwrap())
            .publish_subscribe::<[u8]>()
            .subscriber_max_buffer_size(200)
            .enable_safe_overflow(false)
            .open_or_create()
            .unwrap();

        let publisher = service
            .publisher_builder()
            .initial_max_slice_len(4 * 1024 * 1024)
            .create()
            .unwrap();

        let log_msgs = log_msg_vector_builder(AMMOUNT);
        barrier_t1.wait();
        publisher.update_connections().unwrap();
        barrier_t1.wait();
        start_time_t1.set(Instant::now()).unwrap();

        for log_msg in log_msgs {
            // This benchmark uses only ArrowMsg, just like the existing small-data builder.
            let LogMsg::ArrowMsg(store_id, arrow_msg) = log_msg else {
                panic!("benchmark_5_small supports only LogMsg::ArrowMsg");
            };
            let batch = arrow_msg.batch.as_ref();
            let store_id_string = store_id.to_string();
            let store_id_bytes = store_id_string.as_bytes();

            // Arrow IPC has no protobuf-style encoded_len(). Count the output
            // first without allocating a temporary Arrow-IPC byte vector.
            struct ByteCounter(usize);
            impl std::io::Write for ByteCounter {
                fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                    self.0 = self
                        .0
                        .checked_add(bytes.len())
                        .ok_or_else(|| std::io::Error::other("Arrow IPC length overflow"))?;
                    Ok(bytes.len())
                }
                fn flush(&mut self) -> std::io::Result<()> {
                    Ok(())
                }
            }

            let mut counter = ByteCounter(0);
            {
                let mut writer = re_sdk_types::external::arrow::ipc::writer::StreamWriter::try_new(
                    &mut counter,
                    batch.schema_ref().as_ref(),
                )
                .unwrap();
                writer.write(batch).unwrap();
                writer.finish().unwrap();
            }

            // Custom wire layout:
            // [version:u8=1][kind:u8=1][store_id_len:u32 LE][ipc_len:u32 LE]
            // [StoreId UTF-8][Arrow IPC stream].
            let store_len = u32::try_from(store_id_bytes.len()).unwrap();
            let ipc_len = u32::try_from(counter.0).unwrap();
            let ipc_offset = 10 + store_id_bytes.len();
            let total_len = ipc_offset.checked_add(counter.0).unwrap();

            let mut sample = publisher.loan_slice(total_len).unwrap();
            let payload = sample.payload_mut();
            payload[0] = 1; // Wire format version
            payload[1] = 1; // Message kind: ArrowMsg
            payload[2..6].copy_from_slice(&store_len.to_le_bytes());
            payload[6..10].copy_from_slice(&ipc_len.to_le_bytes());
            payload[10..ipc_offset].copy_from_slice(store_id_bytes);

            // Serialize Arrow IPC directly into the loaned shared-memory slice.
            let mut cursor = std::io::Cursor::new(&mut payload[ipc_offset..]);
            {
                let mut writer = re_sdk_types::external::arrow::ipc::writer::StreamWriter::try_new(
                    &mut cursor,
                    batch.schema_ref().as_ref(),
                )
                .unwrap();
                writer.write(batch).unwrap();
                writer.finish().unwrap();
            }
            assert_eq!(cursor.position() as usize, counter.0);
            sample.send().unwrap();
        }
        done_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("Subscriber hat nicht rechtzeitig bestätigt");
    });

    let t2 = std::thread::spawn(move || -> Duration {
        let node = NodeBuilder::new()
            .create::<iceoryx2::service::ipc_threadsafe::Service>()
            .unwrap();

        let service = node
            .service_builder(&"benchmark_5".try_into().unwrap())
            .publish_subscribe::<[u8]>()
            .subscriber_max_buffer_size(200)
            .enable_safe_overflow(false)
            .open_or_create()
            .unwrap();
        fn benchmark_5_small() -> Duration {
            let barrier = Arc::new(Barrier::new(2));
            let start_time = Arc::new(OnceLock::<Instant>::new());
            let barrier_t1 = Arc::clone(&barrier);
            let start_time_t1 = Arc::clone(&start_time);
            let barrier_t2 = Arc::clone(&barrier);
            let start_time_t2 = Arc::clone(&start_time);
            let (done_tx, done_rx) = std::sync::mpsc::sync_channel::<()>(1);

            let t1 = std::thread::spawn(move || {
                let node = NodeBuilder::new()
                    .create::<iceoryx2::service::ipc_threadsafe::Service>()
                    .unwrap();

                let service = node
                    .service_builder(&"benchmark_5".try_into().unwrap())
                    .publish_subscribe::<[u8]>()
                    .subscriber_max_buffer_size(200)
                    .enable_safe_overflow(false)
                    .open_or_create()
                    .unwrap();

                let publisher = service
                    .publisher_builder()
                    .initial_max_slice_len(4 * 1024 * 1024)
                    .create()
                    .unwrap();

                let log_msgs = log_msg_vector_builder(AMMOUNT);
                barrier_t1.wait();
                publisher.update_connections().unwrap();
                barrier_t1.wait();
                start_time_t1.set(Instant::now()).unwrap();

                for log_msg in log_msgs {
                    // This benchmark uses only ArrowMsg, just like the existing small-data builder.
                    let LogMsg::ArrowMsg(store_id, arrow_msg) = log_msg else {
                        panic!("benchmark_5_small supports only LogMsg::ArrowMsg");
                    };
                    let batch = arrow_msg.batch.as_ref();
                    let store_id_string = store_id.to_string();
                    let store_id_bytes = store_id_string.as_bytes();

                    // Arrow IPC has no protobuf-style encoded_len(). Count the output
                    // first without allocating a temporary Arrow-IPC byte vector.
                    struct ByteCounter(usize);
                    impl std::io::Write for ByteCounter {
                        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                            self.0 = self.0.checked_add(bytes.len()).ok_or_else(|| {
                                std::io::Error::other("Arrow IPC length overflow")
                            })?;
                            Ok(bytes.len())
                        }
                        fn flush(&mut self) -> std::io::Result<()> {
                            Ok(())
                        }
                    }

                    let mut counter = ByteCounter(0);
                    {
                        let mut writer =
                            re_sdk_types::external::arrow::ipc::writer::StreamWriter::try_new(
                                &mut counter,
                                batch.schema_ref().as_ref(),
                            )
                            .unwrap();
                        writer.write(batch).unwrap();
                        writer.finish().unwrap();
                    }

                    // Custom wire layout:
                    // [version:u8=1][kind:u8=1][store_id_len:u32 LE][ipc_len:u32 LE]
                    // [StoreId UTF-8][Arrow IPC stream].
                    let store_len = u32::try_from(store_id_bytes.len()).unwrap();
                    let ipc_len = u32::try_from(counter.0).unwrap();
                    let ipc_offset = 10 + store_id_bytes.len();
                    let total_len = ipc_offset.checked_add(counter.0).unwrap();

                    let mut sample = publisher.loan_slice(total_len).unwrap();
                    let payload = sample.payload_mut();
                    payload[0] = 1; // Wire format version
                    payload[1] = 1; // Message kind: ArrowMsg
                    payload[2..6].copy_from_slice(&store_len.to_le_bytes());
                    payload[6..10].copy_from_slice(&ipc_len.to_le_bytes());
                    payload[10..ipc_offset].copy_from_slice(store_id_bytes);

                    // Serialize Arrow IPC directly into the loaned shared-memory slice.
                    let mut cursor = std::io::Cursor::new(&mut payload[ipc_offset..]);
                    {
                        let mut writer =
                            re_sdk_types::external::arrow::ipc::writer::StreamWriter::try_new(
                                &mut cursor,
                                batch.schema_ref().as_ref(),
                            )
                            .unwrap();
                        writer.write(batch).unwrap();
                        writer.finish().unwrap();
                    }
                    assert_eq!(cursor.position() as usize, counter.0);
                    sample.send().unwrap();
                }
                done_rx
                    .recv_timeout(Duration::from_secs(10))
                    .expect("Subscriber hat nicht rechtzeitig bestätigt");
            });

            let t2 = std::thread::spawn(move || -> Duration {
                let node = NodeBuilder::new()
                    .create::<iceoryx2::service::ipc_threadsafe::Service>()
                    .unwrap();

                let service = node
                    .service_builder(&"benchmark_5".try_into().unwrap())
                    .publish_subscribe::<[u8]>()
                    .subscriber_max_buffer_size(200)
                    .enable_safe_overflow(false)
                    .open_or_create()
                    .unwrap();

                let subscriber = service
                    .subscriber_builder()
                    .buffer_size(200)
                    .create()
                    .unwrap();

                let mut counter = 0;
                let timeout = Duration::from_secs(5);
                // Intentionally retained to match the original benchmark scaffold.
                // Not needed for the direct-Arrow-IPC wire format.
                let mut app_id_injector = re_log_encoding::CachingApplicationIdInjector::default();
                barrier_t2.wait();
                subscriber.update_connections().unwrap();
                barrier_t2.wait();
                loop {
                    if let Some(start) = start_time_t2.get() {
                        if start.elapsed() > timeout {
                            panic!("Benchmark-Timeout: {counter}/{AMMOUNT} Nachrichten");
                        }
                    }
                    while let Some(sample) = subscriber.receive().unwrap() {
                        let bytes = sample.payload();
                        assert!(bytes.len() >= 10, "Incomplete custom Arrow header");
                        assert_eq!(bytes[0], 1, "Unsupported wire format version");
                        assert_eq!(bytes[1], 1, "Expected ArrowMsg kind");

                        let store_len =
                            u32::from_le_bytes(bytes[2..6].try_into().unwrap()) as usize;
                        let ipc_len = u32::from_le_bytes(bytes[6..10].try_into().unwrap()) as usize;
                        let ipc_offset = 10usize.checked_add(store_len).unwrap();
                        let end = ipc_offset.checked_add(ipc_len).unwrap();
                        assert_eq!(end, bytes.len(), "Invalid wire message lengths");

                        let store_id_text = std::str::from_utf8(&bytes[10..ipc_offset]).unwrap();
                        let store_id: StoreId = store_id_text.parse().unwrap();

                        let mut stream =
                            re_sdk_types::external::arrow::ipc::reader::StreamReader::try_new(
                                &bytes[ipc_offset..end],
                                None,
                            )
                            .unwrap();
                        let batch = stream.next().expect("Missing Arrow RecordBatch").unwrap();
                        let chunk_batch = re_sorbet::ChunkBatch::try_from(&batch).unwrap();
                        let _msg = LogMsg::ArrowMsg(
                            store_id,
                            re_log_msg::ArrowMsg {
                                batch: Arc::new(chunk_batch),
                                on_release: None,
                            },
                        );

                        counter += 1;
                        if counter == AMMOUNT {
                            let elapsed = start_time_t2.get().unwrap().elapsed();

                            done_tx.send(()).unwrap();

                            return elapsed;
                        }
                    }
                }
            });

            let duration = t2.join().unwrap();
            t1.join().unwrap();

            duration
        }

        let subscriber = service
            .subscriber_builder()
            .buffer_size(200)
            .create()
            .unwrap();

        let mut counter = 0;
        let timeout = Duration::from_secs(5);
        // Intentionally retained to match the original benchmark scaffold.
        // Not needed for the direct-Arrow-IPC wire format.
        let mut app_id_injector = re_log_encoding::CachingApplicationIdInjector::default();
        barrier_t2.wait();
        subscriber.update_connections().unwrap();
        barrier_t2.wait();
        loop {
            if let Some(start) = start_time_t2.get() {
                if start.elapsed() > timeout {
                    panic!("Benchmark-Timeout: {counter}/{AMMOUNT} Nachrichten");
                }
            }
            while let Some(sample) = subscriber.receive().unwrap() {
                let bytes = sample.payload();
                assert!(bytes.len() >= 10, "Incomplete custom Arrow header");
                assert_eq!(bytes[0], 1, "Unsupported wire format version");
                assert_eq!(bytes[1], 1, "Expected ArrowMsg kind");

                let store_len = u32::from_le_bytes(bytes[2..6].try_into().unwrap()) as usize;
                let ipc_len = u32::from_le_bytes(bytes[6..10].try_into().unwrap()) as usize;
                let ipc_offset = 10usize.checked_add(store_len).unwrap();
                let end = ipc_offset.checked_add(ipc_len).unwrap();
                assert_eq!(end, bytes.len(), "Invalid wire message lengths");

                let store_id_text = std::str::from_utf8(&bytes[10..ipc_offset]).unwrap();
                let store_id: StoreId = store_id_text.parse().unwrap();

                let mut stream = re_sdk_types::external::arrow::ipc::reader::StreamReader::try_new(
                    &bytes[ipc_offset..end],
                    None,
                )
                .unwrap();
                let batch = stream.next().expect("Missing Arrow RecordBatch").unwrap();
                let chunk_batch = re_sorbet::ChunkBatch::try_from(&batch).unwrap();
                let _msg = LogMsg::ArrowMsg(
                    store_id,
                    re_log_msg::ArrowMsg {
                        batch: Arc::new(chunk_batch),
                        on_release: None,
                    },
                );

                counter += 1;
                if counter == AMMOUNT {
                    let elapsed = start_time_t2.get().unwrap().elapsed();

                    done_tx.send(()).unwrap();

                    return elapsed;
                }
            }
        }
    });

    let duration = t2.join().unwrap();
    t1.join().unwrap();

    duration
}
fn run_benchmark_5_small(runs: u32) {
    let mut durations: Vec<Duration> = Vec::with_capacity(runs as usize);

    for _ in 0..runs {
        durations.push(benchmark_5_small());
    }

    durations.sort();

    let sum: Duration = durations.iter().sum();
    let average = sum / runs;

    let mid = durations.len() / 2;

    let median = if durations.len() % 2 == 0 {
        (durations[mid - 1] + durations[mid]) / 2
    } else {
        durations[mid]
    };

    println!(
        "Benchmark 5 | Runs: {} | Durchschnitt: {:.3} ms | Median: {:.3} ms",
        runs,
        average.as_secs_f64() * 1000.0,
        median.as_secs_f64() * 1000.0
    );
}
fn benchmark_5_big() -> Duration {
    let barrier = Arc::new(Barrier::new(2));
    let start_time = Arc::new(OnceLock::<Instant>::new());
    let barrier_t1 = Arc::clone(&barrier);
    let start_time_t1 = Arc::clone(&start_time);
    let barrier_t2 = Arc::clone(&barrier);
    let start_time_t2 = Arc::clone(&start_time);
    let (done_tx, done_rx) = std::sync::mpsc::sync_channel::<()>(1);

    let t1 = std::thread::spawn(move || {
        let node = NodeBuilder::new()
            .create::<iceoryx2::service::ipc_threadsafe::Service>()
            .unwrap();

        let service = node
            .service_builder(&"benchmark_5".try_into().unwrap())
            .publish_subscribe::<[u8]>()
            .subscriber_max_buffer_size(200)
            .enable_safe_overflow(false)
            .open_or_create()
            .unwrap();

        let publisher = service
            .publisher_builder()
            .initial_max_slice_len(4 * 1024 * 1024)
            .create()
            .unwrap();

        let log_msgs = large_log_msg_vector_builder(AMMOUNT);
        barrier_t1.wait();
        publisher.update_connections().unwrap();
        barrier_t1.wait();
        start_time_t1.set(Instant::now()).unwrap();

        for log_msg in log_msgs {
            // This benchmark uses only ArrowMsg, just like the existing small-data builder.
            let LogMsg::ArrowMsg(store_id, arrow_msg) = log_msg else {
                panic!("benchmark_5_small supports only LogMsg::ArrowMsg");
            };
            let batch = arrow_msg.batch.as_ref();
            let store_id_string = store_id.to_string();
            let store_id_bytes = store_id_string.as_bytes();

            // Arrow IPC has no protobuf-style encoded_len(). Count the output
            // first without allocating a temporary Arrow-IPC byte vector.
            struct ByteCounter(usize);
            impl std::io::Write for ByteCounter {
                fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                    self.0 = self
                        .0
                        .checked_add(bytes.len())
                        .ok_or_else(|| std::io::Error::other("Arrow IPC length overflow"))?;
                    Ok(bytes.len())
                }
                fn flush(&mut self) -> std::io::Result<()> {
                    Ok(())
                }
            }

            let mut counter = ByteCounter(0);
            {
                let mut writer = re_sdk_types::external::arrow::ipc::writer::StreamWriter::try_new(
                    &mut counter,
                    batch.schema_ref().as_ref(),
                )
                .unwrap();
                writer.write(batch).unwrap();
                writer.finish().unwrap();
            }

            // Custom wire layout:
            // [version:u8=1][kind:u8=1][store_id_len:u32 LE][ipc_len:u32 LE]
            // [StoreId UTF-8][Arrow IPC stream].
            let store_len = u32::try_from(store_id_bytes.len()).unwrap();
            let ipc_len = u32::try_from(counter.0).unwrap();
            let ipc_offset = 10 + store_id_bytes.len();
            let total_len = ipc_offset.checked_add(counter.0).unwrap();

            let mut sample = publisher.loan_slice(total_len).unwrap();
            let payload = sample.payload_mut();
            payload[0] = 1; // Wire format version
            payload[1] = 1; // Message kind: ArrowMsg
            payload[2..6].copy_from_slice(&store_len.to_le_bytes());
            payload[6..10].copy_from_slice(&ipc_len.to_le_bytes());
            payload[10..ipc_offset].copy_from_slice(store_id_bytes);

            // Serialize Arrow IPC directly into the loaned shared-memory slice.
            let mut cursor = std::io::Cursor::new(&mut payload[ipc_offset..]);
            {
                let mut writer = re_sdk_types::external::arrow::ipc::writer::StreamWriter::try_new(
                    &mut cursor,
                    batch.schema_ref().as_ref(),
                )
                .unwrap();
                writer.write(batch).unwrap();
                writer.finish().unwrap();
            }
            assert_eq!(cursor.position() as usize, counter.0);
            sample.send().unwrap();
        }
        done_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("Subscriber hat nicht rechtzeitig bestätigt");
    });

    let t2 = std::thread::spawn(move || -> Duration {
        let node = NodeBuilder::new()
            .create::<iceoryx2::service::ipc_threadsafe::Service>()
            .unwrap();

        let service = node
            .service_builder(&"benchmark_5".try_into().unwrap())
            .publish_subscribe::<[u8]>()
            .subscriber_max_buffer_size(200)
            .enable_safe_overflow(false)
            .open_or_create()
            .unwrap();

        let subscriber = service
            .subscriber_builder()
            .buffer_size(200)
            .create()
            .unwrap();

        let mut counter = 0;
        let timeout = Duration::from_secs(5);
        // Intentionally retained to match the original benchmark scaffold.
        // Not needed for the direct-Arrow-IPC wire format.
        let mut app_id_injector = re_log_encoding::CachingApplicationIdInjector::default();
        barrier_t2.wait();
        subscriber.update_connections().unwrap();
        barrier_t2.wait();
        loop {
            if let Some(start) = start_time_t2.get() {
                if start.elapsed() > timeout {
                    panic!("Benchmark-Timeout: {counter}/{AMMOUNT} Nachrichten");
                }
            }
            while let Some(sample) = subscriber.receive().unwrap() {
                let bytes = sample.payload();
                assert!(bytes.len() >= 10, "Incomplete custom Arrow header");
                assert_eq!(bytes[0], 1, "Unsupported wire format version");
                assert_eq!(bytes[1], 1, "Expected ArrowMsg kind");

                let store_len = u32::from_le_bytes(bytes[2..6].try_into().unwrap()) as usize;
                let ipc_len = u32::from_le_bytes(bytes[6..10].try_into().unwrap()) as usize;
                let ipc_offset = 10usize.checked_add(store_len).unwrap();
                let end = ipc_offset.checked_add(ipc_len).unwrap();
                assert_eq!(end, bytes.len(), "Invalid wire message lengths");

                let store_id_text = std::str::from_utf8(&bytes[10..ipc_offset]).unwrap();
                let store_id: StoreId = store_id_text.parse().unwrap();

                let mut stream = re_sdk_types::external::arrow::ipc::reader::StreamReader::try_new(
                    &bytes[ipc_offset..end],
                    None,
                )
                .unwrap();
                let batch = stream.next().expect("Missing Arrow RecordBatch").unwrap();
                let chunk_batch = re_sorbet::ChunkBatch::try_from(&batch).unwrap();
                let _msg = LogMsg::ArrowMsg(
                    store_id,
                    re_log_msg::ArrowMsg {
                        batch: Arc::new(chunk_batch),
                        on_release: None,
                    },
                );

                counter += 1;
                if counter == AMMOUNT {
                    let elapsed = start_time_t2.get().unwrap().elapsed();

                    done_tx.send(()).unwrap();

                    return elapsed;
                }
            }
        }
    });

    let duration = t2.join().unwrap();
    t1.join().unwrap();

    duration
}
fn run_benchmark_5_big(runs: u32) {
    let mut durations: Vec<Duration> = Vec::with_capacity(runs as usize);

    for _ in 0..runs {
        durations.push(benchmark_5_big());
    }

    durations.sort();

    let sum: Duration = durations.iter().sum();
    let average = sum / runs;

    let mid = durations.len() / 2;

    let median = if durations.len() % 2 == 0 {
        (durations[mid - 1] + durations[mid]) / 2
    } else {
        durations[mid]
    };

    println!(
        "Benchmark 5 | Runs: {} | Durchschnitt: {:.3} ms | Median: {:.3} ms",
        runs,
        average.as_secs_f64() * 1000.0,
        median.as_secs_f64() * 1000.0
    );
}
fn benchmark_5_nested() -> Duration {
    let barrier = Arc::new(Barrier::new(2));
    let start_time = Arc::new(OnceLock::<Instant>::new());
    let barrier_t1 = Arc::clone(&barrier);
    let start_time_t1 = Arc::clone(&start_time);
    let barrier_t2 = Arc::clone(&barrier);
    let start_time_t2 = Arc::clone(&start_time);
    let (done_tx, done_rx) = std::sync::mpsc::sync_channel::<()>(1);

    let t1 = std::thread::spawn(move || {
        let node = NodeBuilder::new()
            .create::<iceoryx2::service::ipc_threadsafe::Service>()
            .unwrap();

        let service = node
            .service_builder(&"benchmark_5".try_into().unwrap())
            .publish_subscribe::<[u8]>()
            .subscriber_max_buffer_size(200)
            .enable_safe_overflow(false)
            .open_or_create()
            .unwrap();

        let publisher = service
            .publisher_builder()
            .initial_max_slice_len(4 * 1024 * 1024)
            .create()
            .unwrap();

        let log_msgs = nested_log_msg_vector_builder(AMMOUNT);
        barrier_t1.wait();
        publisher.update_connections().unwrap();
        barrier_t1.wait();
        start_time_t1.set(Instant::now()).unwrap();

        for log_msg in log_msgs {
            // This benchmark uses only ArrowMsg, just like the existing small-data builder.
            let LogMsg::ArrowMsg(store_id, arrow_msg) = log_msg else {
                panic!("benchmark_5_small supports only LogMsg::ArrowMsg");
            };
            let batch = arrow_msg.batch.as_ref();
            let store_id_string = store_id.to_string();
            let store_id_bytes = store_id_string.as_bytes();

            // Arrow IPC has no protobuf-style encoded_len(). Count the output
            // first without allocating a temporary Arrow-IPC byte vector.
            struct ByteCounter(usize);
            impl std::io::Write for ByteCounter {
                fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                    self.0 = self
                        .0
                        .checked_add(bytes.len())
                        .ok_or_else(|| std::io::Error::other("Arrow IPC length overflow"))?;
                    Ok(bytes.len())
                }
                fn flush(&mut self) -> std::io::Result<()> {
                    Ok(())
                }
            }

            let mut counter = ByteCounter(0);
            {
                let mut writer = re_sdk_types::external::arrow::ipc::writer::StreamWriter::try_new(
                    &mut counter,
                    batch.schema_ref().as_ref(),
                )
                .unwrap();
                writer.write(batch).unwrap();
                writer.finish().unwrap();
            }

            // Custom wire layout:
            // [version:u8=1][kind:u8=1][store_id_len:u32 LE][ipc_len:u32 LE]
            // [StoreId UTF-8][Arrow IPC stream].
            let store_len = u32::try_from(store_id_bytes.len()).unwrap();
            let ipc_len = u32::try_from(counter.0).unwrap();
            let ipc_offset = 10 + store_id_bytes.len();
            let total_len = ipc_offset.checked_add(counter.0).unwrap();

            let mut sample = publisher.loan_slice(total_len).unwrap();
            let payload = sample.payload_mut();
            payload[0] = 1; // Wire format version
            payload[1] = 1; // Message kind: ArrowMsg
            payload[2..6].copy_from_slice(&store_len.to_le_bytes());
            payload[6..10].copy_from_slice(&ipc_len.to_le_bytes());
            payload[10..ipc_offset].copy_from_slice(store_id_bytes);

            // Serialize Arrow IPC directly into the loaned shared-memory slice.
            let mut cursor = std::io::Cursor::new(&mut payload[ipc_offset..]);
            {
                let mut writer = re_sdk_types::external::arrow::ipc::writer::StreamWriter::try_new(
                    &mut cursor,
                    batch.schema_ref().as_ref(),
                )
                .unwrap();
                writer.write(batch).unwrap();
                writer.finish().unwrap();
            }
            assert_eq!(cursor.position() as usize, counter.0);
            sample.send().unwrap();
        }
        done_rx
            .recv_timeout(Duration::from_secs(10))
            .expect("Subscriber hat nicht rechtzeitig bestätigt");
    });

    let t2 = std::thread::spawn(move || -> Duration {
        let node = NodeBuilder::new()
            .create::<iceoryx2::service::ipc_threadsafe::Service>()
            .unwrap();

        let service = node
            .service_builder(&"benchmark_5".try_into().unwrap())
            .publish_subscribe::<[u8]>()
            .subscriber_max_buffer_size(200)
            .enable_safe_overflow(false)
            .open_or_create()
            .unwrap();

        let subscriber = service
            .subscriber_builder()
            .buffer_size(200)
            .create()
            .unwrap();

        let mut counter = 0;
        let timeout = Duration::from_secs(5);
        // Intentionally retained to match the original benchmark scaffold.
        // Not needed for the direct-Arrow-IPC wire format.
        let mut app_id_injector = re_log_encoding::CachingApplicationIdInjector::default();
        barrier_t2.wait();
        subscriber.update_connections().unwrap();
        barrier_t2.wait();
        loop {
            if let Some(start) = start_time_t2.get() {
                if start.elapsed() > timeout {
                    panic!("Benchmark-Timeout: {counter}/{AMMOUNT} Nachrichten");
                }
            }
            while let Some(sample) = subscriber.receive().unwrap() {
                let bytes = sample.payload();
                assert!(bytes.len() >= 10, "Incomplete custom Arrow header");
                assert_eq!(bytes[0], 1, "Unsupported wire format version");
                assert_eq!(bytes[1], 1, "Expected ArrowMsg kind");

                let store_len = u32::from_le_bytes(bytes[2..6].try_into().unwrap()) as usize;
                let ipc_len = u32::from_le_bytes(bytes[6..10].try_into().unwrap()) as usize;
                let ipc_offset = 10usize.checked_add(store_len).unwrap();
                let end = ipc_offset.checked_add(ipc_len).unwrap();
                assert_eq!(end, bytes.len(), "Invalid wire message lengths");

                let store_id_text = std::str::from_utf8(&bytes[10..ipc_offset]).unwrap();
                let store_id: StoreId = store_id_text.parse().unwrap();

                let mut stream = re_sdk_types::external::arrow::ipc::reader::StreamReader::try_new(
                    &bytes[ipc_offset..end],
                    None,
                )
                .unwrap();
                let batch = stream.next().expect("Missing Arrow RecordBatch").unwrap();
                let chunk_batch = re_sorbet::ChunkBatch::try_from(&batch).unwrap();
                let _msg = LogMsg::ArrowMsg(
                    store_id,
                    re_log_msg::ArrowMsg {
                        batch: Arc::new(chunk_batch),
                        on_release: None,
                    },
                );

                counter += 1;
                if counter == AMMOUNT {
                    let elapsed = start_time_t2.get().unwrap().elapsed();

                    done_tx.send(()).unwrap();

                    return elapsed;
                }
            }
        }
    });

    let duration = t2.join().unwrap();
    t1.join().unwrap();

    duration
}
fn run_benchmark_5_nested(runs: u32) {
    let mut durations: Vec<Duration> = Vec::with_capacity(runs as usize);

    for _ in 0..runs {
        durations.push(benchmark_5_nested());
    }

    durations.sort();

    let sum: Duration = durations.iter().sum();
    let average = sum / runs;

    let mid = durations.len() / 2;

    let median = if durations.len() % 2 == 0 {
        (durations[mid - 1] + durations[mid]) / 2
    } else {
        durations[mid]
    };

    println!(
        "Benchmark 5 | Runs: {} | Durchschnitt: {:.3} ms | Median: {:.3} ms",
        runs,
        average.as_secs_f64() * 1000.0,
        median.as_secs_f64() * 1000.0
    );
}

fn run_benchmark_grpc_nested(runs: u32) {
    let mut durations: Vec<Duration> = Vec::with_capacity(runs as usize);

    for _ in 0..runs {
        durations.push(benchmark_grpc_nested());
    }

    durations.sort();

    let sum: Duration = durations.iter().sum();
    let average = sum / runs;

    let mid = durations.len() / 2;

    let median = if durations.len() % 2 == 0 {
        (durations[mid - 1] + durations[mid]) / 2
    } else {
        durations[mid]
    };

    println!(
        "gRPC | Runs: {runs} | Durchschnitt: {:.3} ms | Median: {:.3} ms",
        average.as_secs_f64() * 1000.0,
        median.as_secs_f64() * 1000.0
    );
}

fn log_msg_builder() -> anyhow::Result<LogMsg> {
    let points = Points3D::new([[1.0, 2.0, 3.0], [4.0, 5.0, 6.0]]);

    let chunk = Chunk::builder("test/points")
        .with_archetype_auto_row([build_frame_nr(1)], &points)
        .build()?;

    log_msg_from_chunk(chunk)
}

fn log_msg_vector_builder(amount: u32) -> Vec<LogMsg> {
    (0..amount).map(|_| log_msg_builder().unwrap()).collect()
}

fn log_msg_from_chunk(chunk: Chunk) -> anyhow::Result<LogMsg> {
    let arrow_msg = chunk.to_arrow_msg()?;

    Ok(LogMsg::ArrowMsg((*BENCHMARK_STORE_ID).clone(), arrow_msg))
}
fn large_log_msg_builder() -> anyhow::Result<LogMsg> {
    const POINT_COUNT: usize = 100_000;

    // Große Punktwolke erstellen
    let positions: Vec<[f32; 3]> = (0..POINT_COUNT)
        .map(|i| {
            let i = i as f32;

            [
                i * 0.001,
                (i * 0.017).sin() * 100.0,
                (i * 0.031).cos() * 100.0,
            ]
        })
        .collect();

    // Archetype erstellen
    let points = Points3D::new(positions);

    // Chunk erstellen
    let chunk = Chunk::builder("test/large_pointcloud")
        .with_archetype_auto_row([build_frame_nr(1)], &points)
        .build()?;

    log_msg_from_chunk(chunk)
}
fn large_log_msg_vector_builder(amount: u32) -> Vec<LogMsg> {
    (0..amount)
        .map(|_| large_log_msg_builder().unwrap())
        .collect()
}
fn wrap_arrow_list(
    child: ArrayRef,
    lengths: impl IntoIterator<Item = usize>,
    field_name: &str,
) -> ArrayRef {
    let field = Arc::new(Field::new(field_name, child.data_type().clone(), false));

    let offsets = OffsetBuffer::<i32>::from_lengths(lengths);

    Arc::new(ListArray::new(field, offsets, child, None))
}
fn nested_log_msg_builder() -> anyhow::Result<LogMsg> {
    const CLUSTERS: usize = 6;
    const GROUPS_PER_CLUSTER: usize = 8;
    const POINTS_PER_GROUP: usize = 100;

    const TOTAL_POINTS: usize = CLUSTERS * GROUPS_PER_CLUSTER * POINTS_PER_GROUP;

    // 1. Unterschiedliche Datenfelder erstellen
    let x = Float32Array::from_iter_values((0..TOTAL_POINTS).map(|i| i as f32 * 0.01));

    let y = Float32Array::from_iter_values((0..TOTAL_POINTS).map(|i| (i as f32 * 0.03).sin()));

    let z = Float32Array::from_iter_values((0..TOTAL_POINTS).map(|i| (i as f32 * 0.07).cos()));

    let confidence =
        Float32Array::from_iter_values((0..TOTAL_POINTS).map(|i| 0.5 + (i % 50) as f32 / 100.0));

    let labels = StringArray::from_iter_values(
        (0..TOTAL_POINTS).map(|i| format!("sensor/cluster/object_{i:06}/measurement")),
    );

    // 2. Alle Datenfelder zu einem Arrow Struct zusammenfassen
    let struct_array: ArrayRef = Arc::new(StructArray::from(vec![
        (
            Arc::new(Field::new("x", DataType::Float32, false)),
            Arc::new(x) as ArrayRef,
        ),
        (
            Arc::new(Field::new("y", DataType::Float32, false)),
            Arc::new(y) as ArrayRef,
        ),
        (
            Arc::new(Field::new("z", DataType::Float32, false)),
            Arc::new(z) as ArrayRef,
        ),
        (
            Arc::new(Field::new("confidence", DataType::Float32, false)),
            Arc::new(confidence) as ArrayRef,
        ),
        (
            Arc::new(Field::new("label", DataType::Utf8, false)),
            Arc::new(labels) as ArrayRef,
        ),
    ]));

    // 3. Erste Verschachtelung:
    //    48 Listen mit jeweils 100 Struct-Einträgen
    let level_1 = wrap_arrow_list(
        struct_array,
        std::iter::repeat_n(POINTS_PER_GROUP, CLUSTERS * GROUPS_PER_CLUSTER),
        "measurements",
    );

    // 4. Zweite Verschachtelung:
    //    6 Listen mit jeweils 8 Gruppen
    let level_2 = wrap_arrow_list(
        level_1,
        std::iter::repeat_n(GROUPS_PER_CLUSTER, CLUSTERS),
        "groups",
    );

    // 5. Dritte Verschachtelung:
    //    Eine Liste mit 6 Clustern
    let level_3 = wrap_arrow_list(level_2, [CLUSTERS], "clusters");

    // 6. Eigenen Rerun ComponentDescriptor erstellen
    let descriptor = ComponentDescriptor::partial("benchmark.nested_measurements");

    // 7. Chunk mit der verschachtelten Komponente erstellen
    let chunk = Chunk::builder("test/complex/sensors/measurements")
        .with_row(RowId::new(), [build_frame_nr(1)], [(descriptor, level_3)])
        .build()?;

    // 8. Application-Level LogMsg erstellen
    log_msg_from_chunk(chunk)
}
fn nested_log_msg_vector_builder(amount: u32) -> Vec<LogMsg> {
    (0..amount)
        .map(|_| nested_log_msg_builder().unwrap())
        .collect()
}
