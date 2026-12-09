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
