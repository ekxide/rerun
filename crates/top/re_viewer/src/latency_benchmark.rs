use re_chunk::ChunkId;
use re_log_types::StoreId;
use std::fs::File;
use std::io::{self, Write};

#[derive(Debug)]
pub(crate) struct ChunkLatencyMeasurement {
    pub store_id: StoreId,
    pub chunk_id: ChunkId,

    pub log_ns: u128,
    pub chunk_creation_ns: u128,
    pub sink_ns: Option<u128>,
    pub ipc_encode_ns: Option<u128>,
    pub ipc_decode_ns: Option<u128>,
    pub ingest_ns: u128,
    pub ingest_start_ns: u128,
    pub ingest_end_ns: u128,

    pub num_rows: usize,
    pub payload_bytes: usize,

    pub is_benchmark_data: bool,
}
impl ChunkLatencyMeasurement {
    pub fn batch_latency_ns(&self) -> Option<u128> {
        self.chunk_creation_ns.checked_sub(self.log_ns)
    }

    pub fn decode_to_ingest_latency_ns(&self) -> Option<u128> {
        self.ingest_start_ns.checked_sub(self.ipc_decode_ns?)
    }

    pub fn database_insertion_latency_ns(&self) -> Option<u128> {
        self.ingest_ns.checked_sub(self.ingest_start_ns)
    }

    pub fn chunk_to_sink_latency_ns(&self) -> Option<u128> {
        self.sink_ns?.checked_sub(self.chunk_creation_ns)
    }

    pub fn sink_to_encode_latency_ns(&self) -> Option<u128> {
        self.ipc_encode_ns?.checked_sub(self.sink_ns?)
    }

    pub fn encode_to_decode_latency_ns(&self) -> Option<u128> {
        self.ipc_decode_ns?.checked_sub(self.ipc_encode_ns?)
    }

    pub fn sink_to_decode_latency_ns(&self) -> Option<u128> {
        self.ipc_decode_ns?.checked_sub(self.sink_ns?)
    }

    pub fn viewer_ingest_latency_ns(&self) -> Option<u128> {
        self.ingest_ns.checked_sub(self.ipc_decode_ns?)
    }

    pub fn end_to_end_latency_ns(&self) -> Option<u128> {
        self.ingest_ns.checked_sub(self.log_ns)
    }

    pub fn store_event_processing_latency_ns(&self) -> Option<u128> {
        self.ingest_ns.checked_sub(self.ingest_end_ns)
    }
}

#[derive(Debug)]
pub(crate) struct LatencyStatistics {
    pub count: usize,
    pub min_ns: u128,
    pub max_ns: u128,
    pub mean_ns: f64,
    pub median_ns: f64,
    pub std_dev_ns: f64,
}

#[derive(Debug)]
pub struct ThroughputStatistics {
    pub total_chunks: usize,
    pub total_rows: usize,
    pub total_payload_bytes: usize,

    pub duration_secs: f64,

    pub chunks_per_sec: f64,
    pub rows_per_sec: f64,
    pub payload_mib_per_sec: f64,

    pub sender_mib_per_sec: Option<f64>,
    pub receiver_mib_per_sec: Option<f64>,
    pub ingest_mib_per_sec: Option<f64>,

    pub total_logged_rows: usize,
    pub missing_rows: usize,
    pub data_completeness_percent: Option<f64>,
}

impl LatencyStatistics {
    pub fn from_samples(mut samples: Vec<u128>) -> Option<Self> {
        let count = samples.len();

        let min_ns = *samples.iter().min()?;
        let max_ns = *samples.iter().max()?;

        let mean_ns = samples.iter().map(|&value| value as f64).sum::<f64>() / count as f64;

        samples.sort_unstable();

        // Median
        let median_ns = if count % 2 == 0 {
            (samples[count / 2 - 1] as f64 + samples[count / 2] as f64) / 2.0
        } else {
            samples[count / 2] as f64
        };

        // Variance
        let variance = samples
            .iter()
            .map(|&value| (value as f64 - mean_ns).powi(2))
            .sum::<f64>()
            / count as f64;

        // Standard deviation
        let std_dev_ns = variance.sqrt();

        Some(Self {
            count,
            min_ns,
            max_ns,
            mean_ns,
            median_ns,
            std_dev_ns,
        })
    }
}

impl ThroughputStatistics {
    pub fn from_measurements(
        measurements: &[ChunkLatencyMeasurement],
        total_logged_rows: usize,
    ) -> Option<Self> {
        let measurements: Vec<_> = measurements
            .iter()
            .filter(|m| m.is_benchmark_data)
            .collect();

        let start_ns = measurements.iter().map(|m| m.log_ns).min()?;

        let end_ns = measurements.iter().map(|m| m.ingest_ns).max()?;

        let duration_ns = end_ns.checked_sub(start_ns)?;
        let duration_secs = duration_ns as f64 / 1_000_000_000.0;

        if duration_secs <= 0.0 {
            return None;
        }

        let total_chunks = measurements.len();

        let total_rows: usize = measurements.iter().map(|m| m.num_rows).sum();

        let missing_rows = total_logged_rows.saturating_sub(total_rows);

        let data_completeness_percent = if total_logged_rows > 0 {
            Some(total_rows as f64 / total_logged_rows as f64 * 100.0)
        } else {
            None
        };

        let total_payload_bytes: usize = measurements.iter().map(|m| m.payload_bytes).sum();

        Some(Self {
            total_chunks,
            total_rows,
            total_payload_bytes,
            duration_secs,

            total_logged_rows,
            missing_rows,
            data_completeness_percent,

            chunks_per_sec: total_chunks as f64 / duration_secs,

            rows_per_sec: total_rows as f64 / duration_secs,

            payload_mib_per_sec: total_payload_bytes as f64 / (1024.0 * 1024.0) / duration_secs,

            sender_mib_per_sec: Self::calculate_throughput(&measurements, |m| m.sink_ns),

            receiver_mib_per_sec: Self::calculate_throughput(&measurements, |m| m.ipc_decode_ns),

            ingest_mib_per_sec: Self::calculate_throughput(&measurements, |m| Some(m.ingest_ns)),
        })
    }

    fn calculate_throughput(
        measurements: &[&ChunkLatencyMeasurement],
        timestamp: impl Fn(&ChunkLatencyMeasurement) -> Option<u128>,
    ) -> Option<f64> {
        let mut start_ns = u128::MAX;
        let mut end_ns = 0;
        let mut total_bytes = 0usize;
        let mut first_chunk_bytes = 0usize;
        let mut count = 0usize;

        for measurement in measurements {
            if let Some(ns) = timestamp(measurement) {
                if ns < start_ns {
                    start_ns = ns;
                    first_chunk_bytes = measurement.payload_bytes;
                } else if ns == start_ns {
                    first_chunk_bytes += measurement.payload_bytes;
                }

                end_ns = end_ns.max(ns);

                total_bytes += measurement.payload_bytes;
                count += 1;
            }
        }

        if count < 2 {
            return None;
        }

        let duration_ns = end_ns.checked_sub(start_ns)?;

        if duration_ns == 0 {
            return None;
        }

        let duration_secs = duration_ns as f64 / 1_000_000_000.0;

        // Exclude bytes at the start of the measurement interval.
        let measured_bytes = total_bytes.checked_sub(first_chunk_bytes)?;

        Some(measured_bytes as f64 / (1024.0 * 1024.0) / duration_secs)
    }

    pub fn export_csv(&self, path: &str) -> std::io::Result<()> {
        use std::io::Write;

        let mut file = std::fs::File::create(path)?;

        writeln!(file, "metric,value")?;

        writeln!(file, "total_chunks,{}", self.total_chunks)?;
        writeln!(file, "total_rows,{}", self.total_rows)?;
        writeln!(file, "total_payload_bytes,{}", self.total_payload_bytes)?;

        writeln!(file, "duration_secs,{}", self.duration_secs)?;
        writeln!(file, "chunks_per_sec,{}", self.chunks_per_sec)?;
        writeln!(file, "rows_per_sec,{}", self.rows_per_sec)?;
        writeln!(file, "payload_mib_per_sec,{}", self.payload_mib_per_sec)?;

        for (metric, value) in [
            ("sender_mib_per_sec", self.sender_mib_per_sec),
            ("receiver_mib_per_sec", self.receiver_mib_per_sec),
            ("ingest_mib_per_sec", self.ingest_mib_per_sec),
        ] {
            if let Some(value) = value {
                writeln!(file, "{metric},{value}")?;
            } else {
                writeln!(file, "{metric},")?;
            }
        }

        writeln!(file, "total_logged_rows,{}", self.total_logged_rows)?;

        writeln!(file, "missing_rows,{}", self.missing_rows)?;

        if let Some(value) = self.data_completeness_percent {
            writeln!(file, "data_completeness_percent,{value}")?;
        } else {
            writeln!(file, "data_completeness_percent,")?;
        }

        Ok(())
    }
}

#[derive(Debug)]
pub(crate) struct BenchmarkStatistics {
    pub batch: Option<LatencyStatistics>,
    pub chunk_to_sink: Option<LatencyStatistics>,
    pub sink_to_encode: Option<LatencyStatistics>,
    pub encode_to_decode: Option<LatencyStatistics>,
    pub sink_to_decode: Option<LatencyStatistics>,
    pub viewer_ingest: Option<LatencyStatistics>,
    pub end_to_end: Option<LatencyStatistics>,
    pub decode_to_ingest: Option<LatencyStatistics>,
    pub database_insertion: Option<LatencyStatistics>,
    pub store_event_processing: Option<LatencyStatistics>,
}

impl BenchmarkStatistics {
    pub fn from_measurements(measurements: &[ChunkLatencyMeasurement]) -> Self {
        let calculate = |metric: fn(&ChunkLatencyMeasurement) -> Option<u128>| {
            LatencyStatistics::from_samples(measurements.iter().filter_map(metric).collect())
        };

        Self {
            batch: calculate(ChunkLatencyMeasurement::batch_latency_ns),
            chunk_to_sink: calculate(ChunkLatencyMeasurement::chunk_to_sink_latency_ns),
            sink_to_encode: calculate(ChunkLatencyMeasurement::sink_to_encode_latency_ns),
            encode_to_decode: calculate(ChunkLatencyMeasurement::encode_to_decode_latency_ns),
            sink_to_decode: calculate(ChunkLatencyMeasurement::sink_to_decode_latency_ns),
            viewer_ingest: calculate(ChunkLatencyMeasurement::viewer_ingest_latency_ns),
            end_to_end: calculate(ChunkLatencyMeasurement::end_to_end_latency_ns),
            decode_to_ingest: calculate(ChunkLatencyMeasurement::decode_to_ingest_latency_ns),
            database_insertion: calculate(ChunkLatencyMeasurement::database_insertion_latency_ns),
            store_event_processing: calculate(
                ChunkLatencyMeasurement::store_event_processing_latency_ns,
            ),
        }
    }
    pub fn export_csv(&self, path: &str) -> io::Result<()> {
        let mut file = File::create(path)?;

        writeln!(
            file,
            "metric,count,min_ns,max_ns,mean_ns,median_ns,std_dev_ns"
        )?;

        let metrics = [
            ("batch", &self.batch),
            ("chunk_to_sink", &self.chunk_to_sink),
            ("sink_to_encode", &self.sink_to_encode),
            ("encode_to_decode", &self.encode_to_decode),
            ("sink_to_decode", &self.sink_to_decode),
            ("decode_to_ingest", &self.decode_to_ingest),
            ("database_insertion", &self.database_insertion),
            ("store_event_processing", &self.store_event_processing),
            ("viewer_ingest", &self.viewer_ingest),
            ("end_to_end", &self.end_to_end),
        ];

        for (name, statistics) in metrics {
            if let Some(stats) = statistics {
                writeln!(
                    file,
                    "{},{},{},{},{},{},{}",
                    name,
                    stats.count,
                    stats.min_ns,
                    stats.max_ns,
                    stats.mean_ns,
                    stats.median_ns,
                    stats.std_dev_ns,
                )?;
            } else {
                writeln!(file, "{},0,,,,,", name)?;
            }
        }

        Ok(())
    }
}
