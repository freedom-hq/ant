//! bee's chunk-stream protobuf messages (`bee/pkg/api/pb/chunkstream.proto`,
//! the `bee-chunk-stream-v1` WebSocket subprotocol), shared by the gateway's
//! `/chunks/stream` server and the relay client ([`crate::relay_client`]).

/// The WebSocket subprotocol these messages travel under.
pub const SUBPROTOCOL: &str = "bee-chunk-stream-v1";

/// A client's download (`Get`) or upload (`Put`).
#[derive(Clone, PartialEq, prost::Message)]
pub struct Request {
    #[prost(oneof = "request::Body", tags = "1, 2")]
    pub body: Option<request::Body>,
}

pub mod request {
    #[derive(Clone, PartialEq, prost::Oneof)]
    pub enum Body {
        #[prost(message, tag = "1")]
        Get(super::GetRequest),
        #[prost(message, tag = "2")]
        Put(super::PutRequest),
    }
}

/// Whether a retrieved chunk is cached (`CACHE_DEFAULT`: the
/// connection's `Swarm-Cache` / `?cache=`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum CacheOption {
    Default = 0,
    Disable = 1,
    Enable = 2,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct GetRequest {
    /// 32-byte chunk address (CAC or SOC).
    #[prost(bytes = "vec", tag = "1")]
    pub address: Vec<u8>,
    #[prost(enumeration = "CacheOption", tag = "2")]
    pub cache: i32,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct PutRequest {
    /// 32-byte address the data must rebuild to.
    #[prost(bytes = "vec", tag = "1")]
    pub address: Vec<u8>,
    /// CAC: `span ‖ payload`; SOC: `id ‖ sig ‖ span ‖ payload`.
    #[prost(bytes = "vec", tag = "2")]
    pub data: Vec<u8>,
    /// Pre-signed 113-byte postage stamp; wins over `batch_id`.
    #[prost(bytes = "vec", tag = "3")]
    pub stamp: Vec<u8>,
    /// 32-byte batch for the node to stamp with.
    #[prost(bytes = "vec", tag = "4")]
    pub batch_id: Vec<u8>,
}

/// The node's reply, with the request's body type.
#[derive(Clone, PartialEq, prost::Message)]
pub struct Response {
    #[prost(oneof = "response::Body", tags = "1, 2")]
    pub body: Option<response::Body>,
}

pub mod response {
    #[derive(Clone, PartialEq, prost::Oneof)]
    pub enum Body {
        #[prost(message, tag = "1")]
        Get(super::GetResponse),
        #[prost(message, tag = "2")]
        Put(super::PutResponse),
    }
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct GetResponse {
    #[prost(bytes = "vec", tag = "1")]
    pub address: Vec<u8>,
    #[prost(enumeration = "Status", tag = "2")]
    pub status: i32,
    #[prost(bytes = "vec", tag = "3")]
    pub data: Vec<u8>,
    #[prost(string, tag = "4")]
    pub error: String,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct PutResponse {
    #[prost(bytes = "vec", tag = "1")]
    pub address: Vec<u8>,
    #[prost(enumeration = "Status", tag = "2")]
    pub status: i32,
    #[prost(string, tag = "3")]
    pub error: String,
}

/// Outcome of a request (bee's `STATUS_*`; `Unspecified` is never
/// sent).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum Status {
    Unspecified = 0,
    Ok = 1,
    NotFound = 2,
    Error = 3,
    BadRequest = 4,
    Busy = 5,
    Unavailable = 6,
}
