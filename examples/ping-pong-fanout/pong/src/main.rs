//! pong demonstrates explicit typed ports in a namespaced deployment.

use reiny::prelude::*;

use crate::dependencies::ping::Ping;
use crate::exported_types::Pong;

#[reiny::main(engine = reiny_engine_zenoh::Zenoh)]
async fn main(cloudy: ModuleContext) -> reiny::Result<()> {
    let pongs = cloudy.output::<Pong>("pong")?;
    let mut pings = cloudy.input::<Ping>("ping")?;
    cloudy.ready()?;

    tracing::info!(id = %cloudy.id(), "pong instance ready");

    while let Some(ping) = pings.recv().await {
        pongs
            .send(Pong {
                seq: ping.seq,
                from: cloudy.id().to_string(),
                replied_unix: cloudy.now_unix(),
            })
            .await?;
        tracing::info!(seq = ping.seq, "pong →");
    }

    Ok(())
}
