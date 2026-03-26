use std::sync::{Arc, Mutex};

use canarylease::controller::Controller;
use canarylease::server;

#[tokio::main]
async fn main() {
    let ctrl = Arc::new(Mutex::new(Controller::new()));
    let app = server::router(ctrl);

    let listener = tokio::net::TcpListener::bind("0.0.0.0:3000")
        .await
        .unwrap();
    println!("CanaryLease controller listening on 0.0.0.0:3000");
    axum::serve(listener, app).await.unwrap();
}
