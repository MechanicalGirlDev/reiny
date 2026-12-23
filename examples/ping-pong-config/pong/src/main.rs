//! pong demonstrates explicit typed ports in a namespaced deployment.

use std::time::Duration;

use reiny::prelude::*;

use crate::dependencies::ping::Ping;
use crate::exported_types::Pong;

#[reiny::main(engine = reiny_engine_zenoh::Zenoh)]
async fn main(cloudy: ModuleContext) -> reiny::Result<()> {
    let cfg = cloudy.config();
    // `[config]` integers are signed: refuse a negative delay instead of waiting for it.
    let delay = Duration::from_millis(u64::try_from(cfg.delay_ms)?);
    tracing::info!(reply = %cfg.reply, delay_ms = cfg.delay_ms, "pong configured");

    let pongs = cloudy.output::<Pong>("pong")?;
    let mut pings = cloudy.input::<Ping>("ping")?;
    cloudy.ready()?;

    while let Some(ping) = pings.recv().await {
        tracing::info!(seq = ping.seq, "← ping");
        tokio::time::sleep(delay).await;
        pongs
            .send(Pong {
                seq: ping.seq,
                message: cfg.reply.clone(),
                replied_unix: cloudy.now_unix(),
            })
            .await?;
        tracing::info!(seq = ping.seq, "pong →");
    }

    Ok(())
}
