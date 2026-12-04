use re_chunk::ChunkId;
use re_log_types::StoreId;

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
}
impl ChunkLatencyMeasurement {
    pub fn batch_latency_ns(&self) -> Option<u128> {
        self.chunk_creation_ns.checked_sub(self.log_ns)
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
    pub fn from_samples(samples: Vec<u128>) -> Option<Self> {
        let count = samples.len();

        let min_ns = *samples.iter().min()?;
        let max_ns = *samples.iter().max()?;

        let mean_ns = samples.iter().map(|&value| value as f64).sum::<f64>() / count as f64;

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
        }
    }
}
