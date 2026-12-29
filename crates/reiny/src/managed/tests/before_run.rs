//! The gates of the typed ports of a hosted component that is not running yet.

use super::*;
use crate::CallError;
use crate::bindings::{PortKind, Retention};
use crate::managed::HostedOptions;

/// A context as a host opens it: it may not send until `release_sends`.
async fn hosted(bus: &Arc<Local>, binding: ModuleBindings) -> crate::Result<ModuleContext> {
    Ok(ModuleContext::open_hosted(HostedOptions {
        domain: DOMAIN.into(),
        bindings: binding,
        config: None,
        engine: bus.clone(),
    })
    .await?)
}

fn rpc_contract() -> EndpointContract {
    EndpointContract {
        kind: PortKind::Rpc,
        response: Some(Probe::TYPE_NAME.into()),
        ..contract(OtherProbe::TYPE_NAME)
    }
}

/// The first answer to a `get` or a call on `key`, if there is one.
async fn first_reply(
    bus: &Local,
    key: &Key,
    payload: Option<Vec<u8>>,
) -> crate::Result<Option<Result<Vec<u8>, String>>> {
    let attachment = payload
        .as_ref()
        .and_then(|_| crate::bus_metadata::fingerprint(Some(OtherProbe::SCHEMA_FINGERPRINT)));
    let params = QueryParams {
        payload,
        attachment,
        timeout: PATIENCE,
    };
    let mut replies = bus.query(key, params)?;
    Ok(timeout(PATIENCE, replies.next()).await?.map(|reply| {
        reply
            .map(|sample| sample.payload)
            .map_err(|message| String::from_utf8_lossy(&message).into_owned())
    }))
}

fn refused(error: &str, verb: &str) -> bool {
    error.contains(&format!("cannot {verb} before run()"))
}

#[tokio::test]
async fn a_typed_caller_cannot_call_before_run() -> crate::Result<()> {
    let bus = Arc::new(Local::new());
    let mut binding = bindings(RECEIVER);
    binding.inputs.insert(
        "rpc".into(),
        InputBinding {
            contract: rpc_contract(),
            sources: vec![endpoint(SENDER, "rpc")],
        },
    );
    let client = hosted(&bus, binding).await?;
    let caller = client.rpc_client::<OtherProbe>("rpc")?;

    let outcome = timeout(PATIENCE, caller.call(OtherProbe { value: 1 })).await?;

    assert!(
        matches!(&outcome, Err(CallError::Engine(error)) if refused(&error.to_string(), "call")),
        "{outcome:?}"
    );
    Ok(())
}

#[tokio::test]
async fn a_latched_value_refused_before_run_is_not_replayed() -> crate::Result<()> {
    let bus = Arc::new(Local::new());
    let mut binding = bindings(SENDER);
    let mut latched = contract(Probe::TYPE_NAME);
    latched.retention = Retention::Last;
    binding
        .outputs
        .insert("latched".into(), OutputBinding { contract: latched });
    let server = hosted(&bus, binding).await?;
    let output = server.output::<Probe>("latched")?;
    let key = Key::output(DOMAIN, SENDER, "latched", Probe::TYPE_NAME);

    assert!(output.send(Probe { value: 1 }).await.is_err());
    server.release_sends();
    assert_eq!(first_reply(&bus, &key, None).await?, None);

    output.send(Probe { value: 2 }).await?;
    assert_eq!(
        first_reply(&bus, &key, None).await?,
        Some(Ok(Probe { value: 2 }.encode_to_vec()))
    );
    Ok(())
}

#[tokio::test]
async fn before_run_a_server_still_rejects_what_it_cannot_read_but_replies_nothing()
-> crate::Result<()> {
    let bus = Arc::new(Local::new());
    let mut binding = bindings(SENDER);
    binding.outputs.insert(
        "rpc".into(),
        OutputBinding {
            contract: rpc_contract(),
        },
    );
    let server = hosted(&bus, binding).await?;
    let mut serve = server.rpc_server::<OtherProbe>("rpc")?;
    let key = Key::output(DOMAIN, SENDER, "rpc", OtherProbe::TYPE_NAME);
    let asking = bus.clone();
    let asked = key.clone();
    let unreadable =
        tokio::spawn(async move { first_reply(&asking, &asked, Some(vec![0xff])).await });
    let asking = bus.clone();
    let readable = tokio::spawn(async move {
        let payload = OtherProbe { value: 1 }.encode_to_vec();
        first_reply(&asking, &key, Some(payload)).await
    });

    // The unreadable request is rejected on the way to the readable one.
    let request = timeout(PATIENCE, serve.recv())
        .await?
        .ok_or_else(|| anyhow::anyhow!("no request"))?;
    let replied = request.reply_err("not now").await;

    assert!(
        matches!(&replied, Err(error) if refused(&error.to_string(), "reply")),
        "{replied:?}"
    );
    assert_eq!(readable.await??, None, "the refused reply arrived");
    let rejected = unreadable.await??;
    assert!(
        matches!(&rejected, Some(Err(message)) if message.contains("undecodable request")),
        "{rejected:?}"
    );
    Ok(())
}
