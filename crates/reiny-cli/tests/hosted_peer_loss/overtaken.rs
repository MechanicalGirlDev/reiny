//! Real owner and hosts: an `apply` whose plan reaches the owner after the deployment has
//! been suspended. The test sends what `reiny apply` sends, at the moment it chooses.

use anyhow::{Context, Result, ensure};
use reiny_launch::{DeploymentClient, PreparedDeployment};

use super::fixture::{Deployment, HOSTS, Layout, Net, STEADY, signal, wait};

pub(super) fn an_apply_that_arrives_after_a_suspension() -> Result<()> {
    let net = Net::new()?;
    let main = Deployment::new(&net, "overtaken")?;
    let mut layout = Layout::new(&HOSTS, false);
    layout.suspend = vec![STEADY];
    main.prepare(&net, &layout)?;
    main.apply()?;
    let root = main.root().canonicalize()?;
    let prepared = PreparedDeployment::load_file(&root.join("prepared.json"))?;
    let owner = DeploymentClient::find(&root)?.context("owner")?;
    let began = owner.begin_apply()?;

    let steady = main.status()?["component_hosts"][STEADY]["pid"]
        .as_u64()
        .context("steady")?;
    signal(steady, "-KILL")?;
    wait("the suspension", || {
        Ok(main.status()?["phase"] == "suspended")
    })?;

    let refused = owner
        .apply_since(&prepared, began.revision)
        .err()
        .context("the plan was taken")?;
    ensure!(
        refused
            .to_string()
            .contains("was suspended during this apply"),
        "{refused:#}"
    );
    let status = main.status()?;
    ensure!(status["phase"] == "suspended", "{status:#}");
    ensure!(
        HOSTS
            .iter()
            .all(|host| status["component_hosts"][host]["pid"].is_null()),
        "a host was started: {status:#}"
    );

    // One that begins now asks for a new start.
    main.apply()?;
    ensure!(main.status()?["phase"] == "ready");
    main.stop()?;
    Ok(())
}
