//! `icicle server`: build a route per configured data type and hand them all
//! to one `TaskManager`.

use crate::{
    data::{enabled_carriers, mobile_hotspot_history, usage_stats},
    Settings,
};
use anyhow::Context;
use glacon_helium::task_manager::TaskManager;

#[derive(Debug, clap::Args)]
pub struct Server;

impl Server {
    pub async fn run(&self, settings: &Settings) -> anyhow::Result<()> {
        let mut tasks = TaskManager::builder();

        if let Some(history) = &settings.mobile_hotspot_history {
            let inputs: Vec<_> = history.inputs.keys().cloned().collect();
            tracing::info!(
                route = mobile_hotspot_history::ROUTE,
                ?inputs,
                catalog = %history.output.catalog.catalog_name,
                namespace = %history.table.namespace,
                table = %history.table.name,
                "adding route"
            );
            tasks = tasks.add_task(
                mobile_hotspot_history::route(history)
                    .context("building the mobile_hotspot_history route")?,
            );
        }

        if let Some(usage_stats) = &settings.usage_stats {
            let inputs: Vec<_> = usage_stats.inputs.keys().cloned().collect();
            tracing::info!(
                route = usage_stats::ROUTE,
                ?inputs,
                catalog = %usage_stats.output.catalog.catalog_name,
                namespace = %usage_stats.table.namespace,
                table = %usage_stats.table.name,
                "adding route"
            );
            tasks = tasks.add_task(
                usage_stats::route(usage_stats).context("building the usage_stats route")?,
            );
        }

        if let Some(enabled_carriers) = &settings.enabled_carriers {
            let inputs: Vec<_> = enabled_carriers.inputs.keys().cloned().collect();
            tracing::info!(
                route = enabled_carriers::ROUTE,
                ?inputs,
                catalog = %enabled_carriers.output.catalog.catalog_name,
                namespace = %enabled_carriers.table.namespace,
                table = %enabled_carriers.table.name,
                "adding route"
            );
            tasks = tasks.add_task(
                enabled_carriers::route(enabled_carriers)
                    .context("building the enabled_carriers route")?,
            );
        }

        // `Settings::validate` has already refused a configuration with no
        // route, so there is at least one here.
        tracing::info!(routes = ?settings.configured(), "starting");

        // glacon owns everything below this line: it supervises each route's
        // own tasks and orders startup and shutdown.
        tasks.build().start().await.map_err(anyhow::Error::from)
    }
}
