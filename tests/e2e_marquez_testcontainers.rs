//! Against a real Marquez in Docker: a run goes in, its job shows up in the lineage graph.
#![cfg(feature = "client")]

use rustlineage::{Client, Dataset};
use std::time::{Duration, Instant};
use testcontainers::{
    GenericImage, ImageExt,
    core::{IntoContainerPort, WaitFor},
    runners::AsyncRunner,
};
use tokio::time::sleep;

const POSTGRES_IMAGE: &str = "postgres";
const POSTGRES_TAG: &str = "14";
const MARQUEZ_IMAGE: &str = "marquezproject/marquez";
const MARQUEZ_TAG: &str = "0.51.1";
// Marquez's own defaults: the image connects as marquez/marquez whatever it is told.
const POSTGRES_DB: &str = "marquez";
const POSTGRES_USER: &str = "marquez";
const POSTGRES_PASSWORD: &str = "marquez";
const API_PORT: u16 = 5000;
const ADMIN_PORT: u16 = 5001;

#[tokio::test]
#[ignore = "requires Docker Desktop and Marquez/PostgreSQL images"]
async fn emits_start_and_complete_into_real_marquez_backend()
-> Result<(), Box<dyn std::error::Error>> {
    let postgres = GenericImage::new(POSTGRES_IMAGE, POSTGRES_TAG)
        .with_exposed_port(5432.tcp())
        // The postgres image logs to stderr.
        .with_wait_for(WaitFor::message_on_stderr(
            "database system is ready to accept connections",
        ))
        .with_startup_timeout(Duration::from_secs(120))
        .with_env_var("POSTGRES_DB", POSTGRES_DB)
        .with_env_var("POSTGRES_USER", POSTGRES_USER)
        .with_env_var("POSTGRES_PASSWORD", POSTGRES_PASSWORD)
        .with_network("bridge")
        .start()
        .await?;

    let postgres_bridge_ip: std::net::IpAddr = postgres.get_bridge_ip_address().await?;

    let marquez = GenericImage::new(MARQUEZ_IMAGE, MARQUEZ_TAG)
        .with_exposed_port(API_PORT.tcp())
        .with_exposed_port(ADMIN_PORT.tcp())
        .with_network("bridge")
        .with_env_var("MARQUEZ_PORT", API_PORT.to_string())
        .with_env_var("MARQUEZ_ADMIN_PORT", ADMIN_PORT.to_string())
        .with_env_var("POSTGRES_HOST", postgres_bridge_ip.to_string())
        .with_env_var("POSTGRES_PORT", "5432")
        .with_env_var("POSTGRES_DB", POSTGRES_DB)
        .with_env_var("POSTGRES_USER", POSTGRES_USER)
        .with_env_var("POSTGRES_PASSWORD", POSTGRES_PASSWORD)
        .with_env_var("SEARCH_ENABLED", "false")
        .with_startup_timeout(Duration::from_secs(120))
        .start()
        .await?;

    let admin_port = marquez.get_host_port_ipv4(ADMIN_PORT.tcp()).await?;
    wait_for_health(&format!("http://127.0.0.1:{admin_port}/healthcheck")).await?;

    let api_port = marquez.get_host_port_ipv4(API_PORT.tcp()).await?;
    let client = Client::builder()
        .url(format!("http://127.0.0.1:{api_port}"))
        .build()?;
    let run = client
        .run("integration", "marquez-contract")
        .input(Dataset::new("integration", "source"))
        .output(Dataset::new("integration", "sink"))
        .start()
        .await?;
    run.complete().await?;

    wait_for_health(&format!("http://127.0.0.1:{admin_port}/healthcheck")).await?;
    assert_job_visible_in_lineage(
        &format!("http://127.0.0.1:{api_port}"),
        "job:integration:marquez-contract",
    )
    .await?;

    Ok(())
}

async fn wait_for_health(url: &str) -> Result<(), Box<dyn std::error::Error>> {
    let client = reqwest::Client::new();
    let deadline = Instant::now() + Duration::from_secs(120);

    loop {
        let outcome = client.get(url).send().await;
        match outcome {
            Ok(response) if response.status().is_success() => return Ok(()),
            _ if Instant::now() >= deadline => {
                let why = match outcome {
                    Ok(response) => response.status().to_string(),
                    Err(error) => error.to_string(),
                };
                return Err(format!("healthcheck at {url} failed: {why}").into());
            }
            _ => sleep(Duration::from_secs(2)).await,
        }
    }
}

async fn assert_job_visible_in_lineage(
    api_base_url: &str,
    node_id: &str,
) -> Result<(), Box<dyn std::error::Error>> {
    let client = reqwest::Client::new();
    let url = format!("{api_base_url}/api/v1/lineage?nodeId={node_id}&depth=1");
    let deadline = Instant::now() + Duration::from_secs(120);

    loop {
        if Instant::now() >= deadline {
            let response = client.get(&url).send().await?;
            let body = response.text().await?;
            return Err(format!("lineage node {node_id} not visible via {url}: {body}").into());
        }

        if let Ok(response) = client.get(&url).send().await
            && response.status().is_success()
        {
            let body = response.text().await?;
            if lineage_graph_contains_node(&body, node_id)? {
                return Ok(());
            }
        }

        sleep(Duration::from_secs(2)).await;
    }
}

fn lineage_graph_contains_node(
    response_body: &str,
    node_id: &str,
) -> Result<bool, Box<dyn std::error::Error>> {
    let value: serde_json::Value = serde_json::from_str(response_body)?;
    let Some(graph) = value.get("graph").and_then(|graph| graph.as_array()) else {
        return Ok(false);
    };

    Ok(graph
        .iter()
        .filter_map(|node| node.get("id").and_then(|id| id.as_str()))
        .any(|id| id == node_id))
}
