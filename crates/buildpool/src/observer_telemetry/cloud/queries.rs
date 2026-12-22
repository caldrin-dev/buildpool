use super::{Aws, AwsConfig, DAY_MS, Ec2Worker, PriceKey, Rate};
use crate::observer_telemetry::{
    capture,
    metrics::{Point, Series, parse_timestamp, timestamp},
};
use anyhow::{Result, ensure};
use aws_sdk_ec2::{primitives::DateTime, types::InstanceType};
use futures::{StreamExt, stream};
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};

type Readings = BTreeMap<String, (Option<Series>, Option<Series>)>;

async fn query<T: DeserializeOwned>(
    config: &AwsConfig,
    region: &str,
    arguments: &[&str],
) -> Result<T> {
    let mut command = crate::aws::cli(config);
    command.args([
        "--region",
        region,
        "--no-cli-pager",
        "--no-cli-auto-prompt",
        "--output",
        "json",
    ]);
    if let Some(profile) = &config.profile {
        command.args(["--profile", profile]);
    }
    command.args(arguments);
    Ok(serde_json::from_slice(
        &capture(&mut command, 2 * 1024 * 1024).await?,
    )?)
}

pub(super) async fn price(
    aws: &Aws,
    config: &AwsConfig,
    key: &PriceKey,
    at_ms: i64,
) -> Result<Option<Rate>> {
    let rate = match key {
        PriceKey::OnDemand(kind) => on_demand(config, kind).await?,
        PriceKey::Spot {
            instance_type,
            zone,
        } => {
            let report = aws
                .ec2()
                .describe_spot_price_history()
                .instance_types(InstanceType::from(instance_type.as_str()))
                .availability_zone(zone)
                .product_descriptions("Linux/UNIX")
                .start_time(DateTime::from_millis(at_ms))
                .max_results(32)
                .send()
                .await?;
            report
                .spot_price_history()
                .iter()
                .filter_map(|entry| {
                    let when = entry.timestamp()?.to_millis().ok()?;
                    (when <= at_ms).then_some((when, price_micros(entry.spot_price()?)?))
                })
                .max_by_key(|(when, _)| *when)
                .map(|(_, rate)| rate)
        }
    };
    Ok(rate.map(|micro_usd| Rate {
        micro_usd,
        observed_ms: at_ms,
    }))
}

async fn on_demand(config: &AwsConfig, instance_type: &str) -> Result<Option<u64>> {
    let filters = [
        ("regionCode", config.region.as_str()),
        ("instanceType", instance_type),
        ("operatingSystem", "Linux"),
        ("tenancy", "Shared"),
        ("preInstalledSw", "NA"),
        ("capacitystatus", "Used"),
        ("operation", "RunInstances"),
        ("licenseModel", "No License required"),
    ]
    .map(|(field, value)| json!({"Type":"TERM_MATCH","Field":field,"Value":value}));
    let response: Products = query(
        config,
        "us-east-1",
        &[
            "pricing",
            "get-products",
            "--service-code",
            "AmazonEC2",
            "--filters",
            &serde_json::to_string(&filters)?,
            "--no-paginate",
            "--max-results",
            "100",
        ],
    )
    .await?;
    Ok(product_rate(&response))
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Products {
    price_list: Vec<String>,
    next_token: Option<String>,
}

fn product_rate(response: &Products) -> Option<u64> {
    if response.next_token.is_some() {
        return None;
    }
    let mut rates = BTreeSet::new();
    for product in &response.price_list {
        let product: Value = serde_json::from_str(product).ok()?;
        let terms = product.pointer("/terms/OnDemand")?.as_object()?;
        for term in terms.values() {
            for dimension in term.get("priceDimensions")?.as_object()?.values() {
                if dimension.get("unit")?.as_str()? == "Hrs"
                    && dimension.get("beginRange")?.as_str()? == "0"
                    && dimension.get("endRange")?.as_str()? == "Inf"
                {
                    rates.insert(price_micros(
                        dimension.pointer("/pricePerUnit/USD")?.as_str()?,
                    )?);
                }
            }
        }
    }
    (rates.len() == 1).then(|| rates.first().copied()).flatten()
}

fn price_micros(input: &str) -> Option<u64> {
    let (whole, fraction) = input.split_once('.').unwrap_or((input, ""));
    if whole.is_empty()
        || !whole.bytes().all(|byte| byte.is_ascii_digit())
        || !fraction.bytes().all(|byte| byte.is_ascii_digit())
    {
        return None;
    }
    let mut rate = whole.parse::<u64>().ok()?.checked_mul(1_000_000)?;
    for (digit, scale) in fraction.bytes().zip([100_000, 10_000, 1_000, 100, 10, 1]) {
        rate = rate.checked_add(u64::from(digit - b'0') * scale)?;
    }
    if fraction
        .as_bytes()
        .get(6)
        .is_some_and(|&digit| digit >= b'5')
    {
        rate = rate.checked_add(1)?;
    }
    Some(rate)
}

pub(super) async fn metrics(
    config: &AwsConfig,
    workers: &[Ec2Worker],
    seen: &BTreeSet<String>,
    at_ms: i64,
) -> Readings {
    let (seen, new): (Vec<_>, Vec<_>) = workers
        .iter()
        .filter(|worker| worker.worker.lifecycle == "running")
        .partition(|worker| seen.contains(&worker.instance_id));
    let batches = seen
        .chunks(12)
        .map(|batch| (batch, 20 * 60_000))
        .chain(new.chunks(12).map(|batch| (batch, DAY_MS)));
    stream::iter(batches)
        .map(|(batch, window)| async move {
            metric_batch(config, batch, at_ms.saturating_sub(window), at_ms)
                .await
                .unwrap_or_default()
        })
        .buffer_unordered(4)
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .flatten()
        .collect()
}

fn metric(id: String, worker: &Ec2Worker, namespace: &str, name: &str, period: u16) -> Value {
    json!({
        "Id":id,"MetricStat":{
            "Metric":{
                "Namespace":namespace,"MetricName":name,
                "Dimensions":[{"Name":"InstanceId","Value":worker.instance_id}],
            },"Period":period,"Stat":"Average",
        },"ReturnData":true,
    })
}

async fn metric_batch(
    config: &AwsConfig,
    workers: &[&Ec2Worker],
    from_ms: i64,
    to_ms: i64,
) -> Result<Readings> {
    let queries: Vec<_> = workers
        .iter()
        .enumerate()
        .flat_map(|(i, worker)| {
            [
                metric(
                    format!("cpu{i}"),
                    worker,
                    "AWS/EC2",
                    "CPUUtilization",
                    worker.cpu_period,
                ),
                metric(format!("mem{i}"), worker, "CWAgent", "mem_used_percent", 60),
            ]
        })
        .collect();
    let response: Metrics = query(
        config,
        &config.region,
        &[
            "cloudwatch",
            "get-metric-data",
            "--metric-data-queries",
            &serde_json::to_string(&queries)?,
            "--start-time",
            &timestamp(from_ms)?,
            "--end-time",
            &timestamp(to_ms)?,
            "--no-paginate",
        ],
    )
    .await?;
    ensure!(
        response.next_token.is_none(),
        "incomplete CloudWatch metric batch"
    );
    let mut results: BTreeMap<_, _> = response
        .metric_data_results
        .into_iter()
        .map(|result| (result.id.clone(), result))
        .collect();
    Ok(workers
        .iter()
        .enumerate()
        .filter_map(|(i, worker)| {
            let cpu = results
                .remove(&format!("cpu{i}"))
                .and_then(|metric| metric.series(worker.cpu_period));
            let memory = results
                .remove(&format!("mem{i}"))
                .and_then(|metric| metric.series(60));
            (cpu.is_some() || memory.is_some()).then(|| (worker.instance_id.clone(), (cpu, memory)))
        })
        .collect())
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Metrics {
    metric_data_results: Vec<MetricData>,
    next_token: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct MetricData {
    id: String,
    status_code: String,
    #[serde(default)]
    timestamps: Vec<String>,
    #[serde(default)]
    values: Vec<f64>,
}

impl MetricData {
    fn series(self, period: u16) -> Option<Series> {
        if !matches!(self.status_code.as_str(), "Complete" | "PartialData")
            || self.timestamps.len() != self.values.len()
        {
            return None;
        }
        Some(Series {
            period_ms: i64::from(period) * 1_000,
            points: self
                .timestamps
                .into_iter()
                .zip(self.values)
                .filter_map(|(at, value)| {
                    Some(Point {
                        at_ms: parse_timestamp(&at)?,
                        value,
                    })
                })
                .collect(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // The path does not exist, so nothing runs even if the guard is lost.
    #[tokio::test]
    #[should_panic(expected = "would run the AWS CLI")]
    async fn a_query_refuses_the_aws_cli_in_unit_tests() {
        let config: AwsConfig =
            toml::from_str("region = 'us-east-2'\ncommand = '/no-such-directory/aws'").unwrap();
        let _ = query::<Value>(&config, "us-east-2", &[]).await;
    }

    #[test]
    fn keeps_cloudwatch_samples_with_utc_offsets() {
        let response: MetricData = serde_json::from_value(json!({
            "Id": "mem0",
            "StatusCode": "Complete",
            "Timestamps": [
                "2026-12-10T21:42:00-08:00",
                "2026-12-11T05:41:00Z",
                "2026-12-11T11:10:00+05:30",
                "2026-12-11T05:39:00+00:00",
                "2026-12-10T21:38:00-08:xx",
            ],
            "Values": [4.0, 9.0, 12.0, 16.0, 20.0],
        }))
        .unwrap();

        let series = response.series(60).unwrap();
        let samples: Vec<_> = series
            .points
            .iter()
            .map(|point| (point.at_ms, point.value))
            .collect();
        assert_eq!(
            samples,
            [
                (1_796_967_720_000, 4.0),
                (1_796_967_660_000, 9.0),
                (1_796_967_600_000, 12.0),
                (1_796_967_540_000, 16.0),
            ]
        );
    }

    #[test]
    fn parses_prices_in_microdollars_without_float_rounding() {
        for (input, expected) in [
            ("1.2354685", Some(1_235_469)),
            ("0.0384", Some(38_400)),
            ("0", Some(0)),
            ("NaN", None),
            ("-1", None),
            ("1.0e-4", None),
        ] {
            assert_eq!(price_micros(input), expected);
        }
    }
}
