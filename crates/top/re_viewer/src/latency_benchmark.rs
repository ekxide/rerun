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
