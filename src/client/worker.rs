use std::{
    collections::BTreeMap,
    convert::Infallible,
    time::Duration,
};

use convex_sync_types::{
    backoff::Backoff,
    AuthenticationToken,
    UdfPath,
};
use tokio::sync::{
    broadcast,
    mpsc,
    oneshot,
};
use tokio_stream::wrappers::BroadcastStream;

use crate::{
    base_client::{
        BaseConvexClient,
        MessageResult,
        SubscriberId,
    },
    client::{
        AuthErrorCallback,
        QueryResults,
        QuerySubscription,
    },
    sync::{
        AuthError,
        AuthErrorAction,
        ProtocolResponse,
        ReconnectProtocolReason,
        ReconnectRequest,
        SyncProtocol,
    },
    value::Value,
    FunctionResult,
};

const INITIAL_BACKOFF: Duration = Duration::from_millis(100);
const MAX_BACKOFF: Duration = Duration::from_secs(15);

pub enum ClientRequest {
    Mutation(
        MutationRequest,
        oneshot::Sender<oneshot::Receiver<FunctionResult>>,
    ),
    Action(
        ActionRequest,
        oneshot::Sender<oneshot::Receiver<FunctionResult>>,
    ),
    Subscribe(
        SubscribeRequest,
        oneshot::Sender<QuerySubscription>,
        mpsc::UnboundedSender<ClientRequest>,
    ),
    Unsubscribe(UnsubscribeRequest),
    Authenticate(AuthenticateRequest),
}

pub struct MutationRequest {
    pub udf_path: UdfPath,
    pub args: BTreeMap<String, Value>,
}

pub struct ActionRequest {
    pub udf_path: UdfPath,
    pub args: BTreeMap<String, Value>,
}

pub struct SubscribeRequest {
    pub udf_path: UdfPath,
    pub args: BTreeMap<String, Value>,
}

pub struct AuthenticateRequest {
    pub token: AuthenticationToken,
}

#[derive(Debug)]
pub struct UnsubscribeRequest {
    pub subscriber_id: SubscriberId,
}

/// Result of worker operations that may require special handling
enum WorkerResult {
    /// Continue normally
    Ok,
    /// Need to reconnect due to protocol error
    Reconnect(ReconnectProtocolReason),
    /// Auth error occurred, needs callback handling
    AuthError(AuthError),
    /// Client should disconnect entirely (reserved for future use)
    #[allow(dead_code)]
    Disconnect,
}

pub async fn worker<T: SyncProtocol>(
    mut protocol_response_receiver: mpsc::Receiver<ProtocolResponse>,
    mut client_request_receiver: mpsc::UnboundedReceiver<ClientRequest>,
    mut watch_sender: broadcast::Sender<QueryResults>,
    mut base_client: BaseConvexClient,
    mut protocol_manager: T,
    on_auth_error: Option<AuthErrorCallback>,
) -> Infallible {
    let mut backoff = Backoff::new(INITIAL_BACKOFF, MAX_BACKOFF);
    loop {
        let result = loop {
            match _worker_once(
                &mut protocol_response_receiver,
                &mut client_request_receiver,
                &mut watch_sender,
                &mut base_client,
                &mut protocol_manager,
            )
            .await
            {
                WorkerResult::Ok => backoff.reset(),
                other => break other,
            }
        };

        match result {
            WorkerResult::Ok => unreachable!(),
            WorkerResult::Reconnect(reason) => {
                let delay = backoff.fail(&mut rand::rng());
                tracing::error!(
                    "Convex Client Worker failed: {reason:?}. Backing off for {delay:?} and \
                     retrying."
                );
                tokio::time::sleep(delay).await;

                // Tell the sync protocol to reconnect followed by an immediate resend of
                // ongoing queries/mutations. It's important these happen together to
                // ensure mutation ordering.
                protocol_manager
                    .reconnect(ReconnectRequest {
                        reason,
                        max_observed_timestamp: base_client.max_observed_timestamp(),
                    })
                    .await;
                base_client.resend_ongoing_queries_mutations();
            },
            WorkerResult::AuthError(auth_error) => {
                // Handle auth error via callback or default behavior
                let action = match &on_auth_error {
                    Some(callback) => callback(&auth_error),
                    None => {
                        tracing::warn!(
                            "Auth error with no callback configured, clearing auth: {}",
                            auth_error.error_message
                        );
                        AuthErrorAction::ClearAuth
                    },
                };

                match action {
                    AuthErrorAction::RefreshToken(new_token) => {
                        tracing::info!("Refreshing auth token after auth error");
                        base_client.set_auth(AuthenticationToken::User(new_token));
                        // Continue without reconnecting - just send the new token
                    },
                    AuthErrorAction::ClearAuth => {
                        tracing::info!("Clearing auth after auth error");
                        base_client.clear_auth();
                        // Continue without reconnecting
                    },
                    AuthErrorAction::Disconnect => {
                        tracing::info!("Disconnecting after auth error");
                        // Signal disconnect and let the reconnect loop handle it
                        protocol_manager
                            .reconnect(ReconnectRequest {
                                reason: format!("AuthError: {}", auth_error.error_message),
                                max_observed_timestamp: base_client.max_observed_timestamp(),
                            })
                            .await;
                        // Don't resend queries - we're disconnecting
                        // The infinite loop will continue but without valid auth
                        // TODO: Consider adding a way to fully terminate the worker
                        base_client.clear_auth();
                    },
                }
            },
            WorkerResult::Disconnect => {
                tracing::info!("Worker disconnecting");
                // For now, just clear auth and continue
                // TODO: Add proper shutdown mechanism
                base_client.clear_auth();
            },
        }
        // We'll flush messages from base_client inside the next call to
        // `_worker_once`.
    }
}

async fn _worker_once<T: SyncProtocol>(
    protocol_response_receiver: &mut mpsc::Receiver<ProtocolResponse>,
    client_request_receiver: &mut mpsc::UnboundedReceiver<ClientRequest>,
    watch_sender: &mut broadcast::Sender<QueryResults>,
    base_client: &mut BaseConvexClient,
    protocol_manager: &mut T,
) -> WorkerResult {
    // If there are any outgoing messages to flush (e.g. from an outer reconnect),
    // do so first.
    if let result @ (WorkerResult::Reconnect(_) | WorkerResult::AuthError(_)) = communicate(
        base_client,
        protocol_response_receiver,
        watch_sender,
        protocol_manager,
    )
    .await
    {
        return result;
    }

    tokio::select! {
        Some(protocol_response) = protocol_response_receiver.recv() => {
            if let result @ (WorkerResult::Reconnect(_) | WorkerResult::AuthError(_)) =
                handle_protocol_response(base_client, watch_sender, protocol_response)
            {
                return result;
            }
        }
        Some(client_request) = client_request_receiver.recv() => {
            match client_request {
                ClientRequest::Subscribe(query, tx, request_sender) => {
                    let watch = watch_sender.subscribe();
                    let SubscribeRequest {
                        udf_path,
                        args,
                    } =  query;
                    let subscriber_id = base_client.subscribe(udf_path, args);
                    if let result @ (WorkerResult::Reconnect(_) | WorkerResult::AuthError(_)) = communicate(
                        base_client,
                        protocol_response_receiver,
                        watch_sender,
                        protocol_manager,
                    )
                    .await
                    {
                        return result;
                    }

                    let watch = BroadcastStream::new(watch);
                    let subscription = QuerySubscription {
                        subscriber_id,
                        request_sender,
                        watch,
                        initial: base_client.latest_results().get(&subscriber_id).cloned(),
                    };
                    let _ = tx.send(subscription);
                },
                ClientRequest::Mutation(mutation, tx) => {
                    let MutationRequest {
                        udf_path,
                        args,
                    } = mutation;
                    let result_receiver = base_client
                        .mutation(udf_path, args);
                        if let result @ (WorkerResult::Reconnect(_) | WorkerResult::AuthError(_)) = communicate(
                            base_client,
                            protocol_response_receiver,
                            watch_sender,
                            protocol_manager,
                        )
                        .await
                        {
                            return result;
                        }
                    let _ = tx.send(result_receiver);
                },
                ClientRequest::Action(action, tx) => {
                    let ActionRequest {
                        udf_path,
                        args,
                    } = action;
                    let result_receiver = base_client
                        .action(udf_path, args);
                        if let result @ (WorkerResult::Reconnect(_) | WorkerResult::AuthError(_)) = communicate(
                            base_client,
                            protocol_response_receiver,
                            watch_sender,
                            protocol_manager,
                        )
                        .await
                        {
                            return result;
                        }
                    let _ = tx.send(result_receiver);
                },
                ClientRequest::Unsubscribe(unsubscribe) => {
                    let UnsubscribeRequest {subscriber_id} = unsubscribe;
                    base_client.unsubscribe(subscriber_id);
                    if let result @ (WorkerResult::Reconnect(_) | WorkerResult::AuthError(_)) = communicate(
                        base_client,
                        protocol_response_receiver,
                        watch_sender,
                        protocol_manager,
                    )
                    .await
                    {
                        return result;
                    }
                },
                ClientRequest::Authenticate(authenticate) => {
                    base_client.set_auth(authenticate.token);
                    if let result @ (WorkerResult::Reconnect(_) | WorkerResult::AuthError(_)) = communicate(
                        base_client,
                        protocol_response_receiver,
                        watch_sender,
                        protocol_manager,
                    )
                    .await
                    {
                        return result;
                    }
                },
            }
        },
        // TODO: this else branch will lead to an infinite loop if both channels
        // are closed
        else => (),
    }
    WorkerResult::Ok
}

/// Flush all messages to the protocol while processing server mesages.
async fn communicate<P: SyncProtocol>(
    base_client: &mut BaseConvexClient,
    protocol_response_receiver: &mut mpsc::Receiver<ProtocolResponse>,
    watch_sender: &mut broadcast::Sender<QueryResults>,
    protocol: &mut P,
) -> WorkerResult {
    while let Some(modification) = base_client.pop_next_message() {
        let mut send_future = protocol.send(modification);
        loop {
            tokio::select! {
               _ = &mut send_future => break,
               // Keep processing protocol responses while waiting so that we
               // don't deadlock with the websocket worker.
               Some(protocol_response) = protocol_response_receiver.recv() => {
                   if let result @ (WorkerResult::Reconnect(_) | WorkerResult::AuthError(_)) =
                       handle_protocol_response(base_client, watch_sender, protocol_response)
                   {
                       return result;
                   }
               }
            }
        }
    }
    WorkerResult::Ok
}

fn handle_protocol_response(
    base_client: &mut BaseConvexClient,
    watch_sender: &mut broadcast::Sender<QueryResults>,
    protocol_response: ProtocolResponse,
) -> WorkerResult {
    match protocol_response {
        ProtocolResponse::ServerMessage(msg) => {
            match base_client.receive_message(msg) {
                MessageResult::Success(Some(subscriber_id_to_latest_value)) => {
                    // Notify watchers of the new consistent query results at new timestamp
                    let _ = watch_sender.send(subscriber_id_to_latest_value);
                },
                MessageResult::Success(None) => {},
                MessageResult::AuthError(auth_error) => {
                    return WorkerResult::AuthError(auth_error);
                },
                MessageResult::ReconnectNeeded(reason) => {
                    return WorkerResult::Reconnect(reason);
                },
            }
        },
        ProtocolResponse::Failure => {
            return WorkerResult::Reconnect("ProtocolFailure".into());
        },
    }
    WorkerResult::Ok
}
