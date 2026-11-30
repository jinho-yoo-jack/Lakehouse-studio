use lakehouse_server::{
    api::{router, ApiOptions},
    application::Application,
    config::Config,
    ports::ExecutionRepository,
    repositories::SqliteRepositories,
    runner_adapter::SparkRunExecutor,
    seed,
    store::Store,
};
use std::sync::Arc;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new("lakehouse_server=info,tower_http=info")),
        )
        .init();
    let config = Config::from_env().map_err(std::io::Error::other)?;
    std::fs::create_dir_all(&config.data_dir)?;
    let mut store =
        Store::open(config.data_dir.join("lakehouse.db")).map_err(std::io::Error::other)?;
    if config.seed {
        let endpoint = std::env::var("LAKEHOUSE_SPARK_ENDPOINT")
            .unwrap_or_else(|_| "sc://127.0.0.1:15002".into());
        seed::bootstrap(&mut store, &endpoint).map_err(std::io::Error::other)?;
    }
    let repositories = Arc::new(SqliteRepositories::new(store));
    let interrupted = repositories
        .interrupt_unfinished()
        .map_err(std::io::Error::other)?;
    if interrupted > 0 {
        tracing::warn!(
            interrupted,
            "unfinished runs marked interrupted; no writes replayed"
        );
    }
    // Composition root: both sides of the strategy contract are explicit here.
    let definitions = lakehouse_core::default_registry();
    let strategies = lakehouse_runner::default_registry().map_err(std::io::Error::other)?;
    let executor = Arc::new(SparkRunExecutor::new(strategies));
    let application = Arc::new(
        Application::new(
            repositories.clone(),
            repositories.clone(),
            repositories,
            executor,
            config.max_parallel,
        )
        .with_definitions(definitions),
    );
    if !config.web_dir.join("index.html").is_file() {
        tracing::warn!("frontend not built; run npm ci --include=dev && npm run build in web/");
    }
    let api = router(
        application,
        ApiOptions {
            api_token: config.api_token,
            web_dir: Some(config.web_dir),
        },
    );
    let listener = tokio::net::TcpListener::bind(config.bind).await?;
    tracing::info!(bind = %config.bind, "Lakehouse Studio is listening");
    axum::serve(listener, api)
        .with_graceful_shutdown(shutdown())
        .await?;
    Ok(())
}

async fn shutdown() {
    let ctrl_c = async {
        if let Err(error) = tokio::signal::ctrl_c().await {
            tracing::error!(%error, "failed to listen for shutdown");
        }
    };
    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut signal) => {
                signal.recv().await;
            }
            Err(error) => tracing::error!(%error, "failed to listen for SIGTERM"),
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! { _ = ctrl_c => {}, _ = terminate => {} }
}
