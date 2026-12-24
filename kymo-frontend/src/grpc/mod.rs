pub mod client;
// Wire contract shared verbatim with the server (lives next to kymo.proto; both crates include it by path). Each side exercises its half — the server emits, the client splices — so the other half is dead code by design.
#[path = "../../../proto/chart_delta.rs"]
#[allow(dead_code)]
pub mod chart_delta;
mod gen;
mod reconnect;
mod routes;
mod ws;
#[path = "../../../proto/ws_rpc.rs"]
#[allow(dead_code)]
pub(crate) mod ws_rpc;

pub use client::{cdn_keys_request_fits, GrpcClient};
pub use gen::proto;
pub use ws::{
    connection, connection_changed, is_stale, merge_versions, not_sent, raise, set_page_visibility,
    subscribe_push, wait_until_page_returns, wait_until_page_visible,
};
pub use ws_rpc::RELOAD_REQUIRED;
