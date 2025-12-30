use async_trait::async_trait;
use convex_sync_types::{
    ClientMessage,
    IdentityVersion,
    Timestamp,
};
use tokio::sync::mpsc;
use url::Url;

use crate::value::Value;

#[cfg(test)]
pub mod testing;
pub mod web_socket_manager;

/// Upon a protocol failure, an explanation of the failure to pass in on
/// reconnect
#[derive(Debug)]
pub struct ReconnectRequest {
    pub reason: ReconnectProtocolReason,
    pub max_observed_timestamp: Option<Timestamp>,
}

pub type ReconnectProtocolReason = String;

pub type ServerMessage = convex_sync_types::ServerMessage<Value>;

/// Information about an authentication error from the server
#[derive(Debug, Clone)]
pub struct AuthError {
    /// The error message describing why authentication failed
    pub error_message: String,
    /// The identity version that was rejected, if known
    pub base_version: Option<IdentityVersion>,
}

/// Action to take when an authentication error occurs
#[derive(Debug, Clone)]
pub enum AuthErrorAction {
    /// Provide a new token to retry authentication
    RefreshToken(String),
    /// Clear the current auth and continue without authentication
    ClearAuth,
    /// Disconnect the client entirely
    Disconnect,
}

#[derive(Debug)]
pub enum ProtocolResponse {
    ServerMessage(ServerMessage),
    Failure,
}

#[derive(Debug)]
/// The state of the Convex WebSocket connection
pub enum WebSocketState {
    /// The WebSocket is open and connected
    Connected,
    /// The WebSocket is closed and connecting/reconnecting
    Connecting,
}

#[async_trait]
pub trait SyncProtocol: Send + Sized {
    async fn open(
        ws_url: Url,
        on_response: mpsc::Sender<ProtocolResponse>,
        on_state_change: Option<mpsc::Sender<WebSocketState>>,
        client_id: &str,
    ) -> anyhow::Result<Self>;
    async fn send(&mut self, message: ClientMessage) -> anyhow::Result<()>;
    async fn reconnect(&mut self, request: ReconnectRequest);
}
