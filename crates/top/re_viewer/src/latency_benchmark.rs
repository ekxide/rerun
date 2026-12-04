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
