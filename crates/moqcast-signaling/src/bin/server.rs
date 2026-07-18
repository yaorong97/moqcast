use axum::{
    extract::{
        ws::{Message, WebSocket, WebSocketUpgrade},
        State,
    },
    http::{HeaderValue, Method},
    response::IntoResponse,
    routing::{get, post},
    Json, Router,
};
use clap::Parser;
use moqcast_core::CreateSessionRequest;
use moqcast_signaling::SessionService;
use std::{net::SocketAddr, path::PathBuf, sync::Arc};
use tokio::net::TcpListener;
use tower_http::{cors::CorsLayer, trace::TraceLayer};
use tracing::{info, warn};
use wtransport::tls::Certificate;

#[derive(Debug, Parser)]
#[command(name = "moqcast-signaling-server")]
struct Args {
    #[arg(long, env = "MOQCAST_SIGNALING_ADDR", default_value = "127.0.0.1:8080")]
    addr: SocketAddr,

    #[arg(
        long,
        env = "MOQCAST_MEDIA_ENDPOINT",
        default_value = "https://127.0.0.1:4443/moq"
    )]
    media_endpoint: String,

    #[arg(
        long,
        env = "MOQCAST_WEB_ORIGIN",
        default_value = "https://127.0.0.1:5173"
    )]
    web_origin: String,

    #[arg(
        long,
        env = "MOQCAST_MEDIA_CERT_PEM",
        default_value = "dev-certs/moqcast-relay.cert.pem"
    )]
    media_cert_pem: PathBuf,
}

#[derive(Clone)]
struct AppState {
    session_service: Arc<SessionService>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "moqcast_signaling=info,tower_http=info".into()),
        )
        .init();

    let args = Args::parse();
    let media_certificate_hash = load_media_certificate_hash(&args.media_cert_pem).await?;
    let state = AppState {
        session_service: Arc::new(SessionService::new(
            args.media_endpoint,
            media_certificate_hash,
        )),
    };

    let cors = CorsLayer::new()
        .allow_origin(args.web_origin.parse::<HeaderValue>()?)
        .allow_methods([Method::GET, Method::POST])
        .allow_headers(tower_http::cors::Any);

    let app = Router::new()
        .route("/healthz", get(healthz))
        .route("/v1/session", post(create_session))
        .route("/v1/ws", get(ws_handler))
        .layer(TraceLayer::new_for_http())
        .layer(cors)
        .with_state(state);

    let listener = TcpListener::bind(args.addr).await?;
    info!("MoqCast signaling server listening on http://{}", args.addr);
    axum::serve(listener, app).await?;
    Ok(())
}

async fn load_media_certificate_hash(path: &PathBuf) -> anyhow::Result<Option<Vec<u8>>> {
    if !path.exists() {
        warn!(
            path = %path.display(),
            "media certificate not found; WebTransport self-signed hash will be omitted"
        );
        return Ok(None);
    }

    let certificate = Certificate::load_pemfile(path).await?;
    let hash = certificate.hash();
    let bytes = hash.as_ref().to_vec();
    info!(
        path = %path.display(),
        hash = ?bytes,
        "loaded media certificate hash"
    );
    Ok(Some(bytes))
}

async fn healthz() -> &'static str {
    "ok"
}

async fn create_session(
    State(state): State<AppState>,
    Json(request): Json<CreateSessionRequest>,
) -> impl IntoResponse {
    let response = state.session_service.create_session(request).await;
    Json(response)
}

async fn ws_handler(State(state): State<AppState>, ws: WebSocketUpgrade) -> impl IntoResponse {
    ws.on_upgrade(|socket| handle_socket(socket, state))
}

async fn handle_socket(mut socket: WebSocket, state: AppState) {
    let snapshot = match serde_json::to_string(&state.session_service.snapshot_event().await) {
        Ok(snapshot) => snapshot,
        Err(error) => {
            warn!(%error, "failed to serialize room snapshot");
            return;
        }
    };
    if socket.send(Message::Text(snapshot)).await.is_err() {
        return;
    }

    let mut events = state.session_service.subscribe_events();
    loop {
        tokio::select! {
            message = socket.recv() => {
                let Some(message) = message else {
                    break;
                };
                match message {
                    Ok(Message::Text(text)) => {
                        info!(%text, "received signaling ws message");
                        if socket.send(Message::Text(text)).await.is_err() {
                            break;
                        }
                    }
                    Ok(Message::Close(_)) => break,
                    Ok(Message::Ping(payload)) => {
                        if socket.send(Message::Pong(payload)).await.is_err() {
                            break;
                        }
                    }
                    Ok(_) => {}
                    Err(error) => {
                        warn!(%error, "websocket error");
                        break;
                    }
                }
            }
            event = events.recv() => {
                match event {
                    Ok(event) => match serde_json::to_string(&event) {
                        Ok(payload) => {
                            if socket.send(Message::Text(payload)).await.is_err() {
                                break;
                            }
                        }
                        Err(error) => warn!(%error, "failed to serialize signaling event"),
                    },
                    Err(error) => warn!(%error, "signaling event stream lagged or closed"),
                }
            }
        }
    }
}
