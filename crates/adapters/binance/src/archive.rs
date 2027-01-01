// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  You may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
// -------------------------------------------------------------------------------------------------

//! Binance public historical kline archive loading.
//!
//! The public archive at `data.binance.vision` provides daily ZIP files containing CSV klines
//! for Spot and USD-M Futures. This module downloads and verifies an archive, parses its CSV
//! rows into the adapter's [`BinanceBar`] type, and leaves orchestration/storage to callers.

use std::{
    io::{Cursor, Read},
    str::FromStr,
    time::Duration,
};

use anyhow::{Context, anyhow, bail, ensure};
use aws_lc_rs::digest;
use csv::ReaderBuilder;
use nautilus_core::UnixNanos;
use nautilus_model::{
    data::bar::{BarType, get_bar_interval_ns},
    enums::{BarAggregation, PriceType},
    types::{Price, Quantity},
};
use nautilus_network::http::{HttpClient, HttpResponse};
use rust_decimal::Decimal;
use zip::ZipArchive;

use crate::{
    common::{
        bar::BinanceBar,
        enums::{BinanceEnvironment, BinanceProductType},
        symbol::format_binance_symbol,
    },
    futures::http::{client::BinanceRawFuturesHttpClient, query::BinanceKlinesParams},
    spot::http::client::BinanceRawSpotHttpClient,
};

/// Base URL for Binance public historical market data archives.
pub const BINANCE_ARCHIVE_BASE_URL: &str = "https://data.binance.vision";

const ARCHIVE_TIMEOUT_SECS: u64 = 120;
const ARCHIVE_MAX_RESPONSE_BYTES: usize = 512 * 1024 * 1024;
const ARCHIVE_MAX_ATTEMPTS: usize = 3;
const ARCHIVE_RETRY_STATUSES: [u16; 6] = [408, 429, 500, 502, 503, 504];
const MICROSECOND_TIMESTAMP_THRESHOLD: u64 = 100_000_000_000_000;

/// Result of loading one Binance daily kline archive.
#[derive(Clone, Debug)]
pub struct KlineArchive {
    /// URL of the downloaded ZIP archive.
    pub source_url: String,
    /// URL of the optional `.CHECKSUM` file.
    pub checksum_url: Option<String>,
    /// Whether a checksum file was present and verified.
    pub checksum_verified: bool,
    /// Original ZIP bytes as downloaded from the archive host.
    pub raw_zip: Vec<u8>,
    /// Parsed Binance bars.
    pub bars: Vec<BinanceBar>,
}

/// Builds the public archive URL for a daily Kline ZIP file.
///
/// # Errors
///
/// Returns an error if the product type, interval, day, or bar type is unsupported.
pub fn archive_url(
    product_type: BinanceProductType,
    bar_type: BarType,
    day: &str,
    base_url: Option<&str>,
) -> anyhow::Result<String> {
    jiff::civil::Date::strptime("%Y-%m-%d", day)
        .with_context(|| format!("invalid archive day '{day}', expected YYYY-MM-DD"))?;
    let interval = archive_interval(bar_type)?;
    let symbol = format_binance_symbol(&bar_type.instrument_id());
    ensure!(
        !symbol.is_empty()
            && symbol
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_'),
        "invalid Binance archive symbol '{symbol}'"
    );
    let market = match product_type {
        BinanceProductType::Spot => "spot",
        BinanceProductType::UsdM => "futures/um",
        other => bail!("Binance archive does not support product type {other:?}"),
    };
    if product_type == BinanceProductType::UsdM && interval == "1s" {
        bail!("Binance USD-M futures archives do not support 1s klines");
    }
    let base = base_url
        .unwrap_or(BINANCE_ARCHIVE_BASE_URL)
        .trim_end_matches('/');
    Ok(format!(
        "{base}/data/{market}/daily/klines/{symbol}/{interval}/{symbol}-{interval}-{day}.zip"
    ))
}

/// Parses a Binance daily Kline ZIP archive into [`BinanceBar`] values.
///
/// `price_precision` and `size_precision` are the instrument precisions used to build Nautilus
/// `Price` and `Quantity` values. The archive timestamps use the same close-time convention as the
/// adapter's REST kline parser: `ts_event` is the close time and `ts_init` is the close boundary.
///
/// # Errors
///
/// Returns an error if the ZIP is malformed, contains no CSV entry, or any CSV row is invalid.
pub fn parse_kline_archive(
    zip_bytes: &[u8],
    bar_type: BarType,
    price_precision: u8,
    size_precision: u8,
) -> anyhow::Result<Vec<BinanceBar>> {
    validate_bar_type(bar_type)?;
    let interval_ns = get_bar_interval_ns(&bar_type).as_u64();
    let mut archive =
        ZipArchive::new(Cursor::new(zip_bytes)).context("invalid Binance kline ZIP archive")?;
    let mut csv_bytes = Vec::new();
    let mut found_csv = false;
    for index in 0..archive.len() {
        let mut entry = archive
            .by_index(index)
            .with_context(|| format!("failed to read ZIP entry {index}"))?;
        if !entry.is_file() {
            continue;
        }
        let name = entry.name().to_ascii_lowercase();
        if name.ends_with(".csv") {
            entry
                .read_to_end(&mut csv_bytes)
                .context("failed to read kline CSV from ZIP archive")?;
            found_csv = true;
            break;
        }
    }
    ensure!(
        found_csv,
        "Binance kline ZIP archive does not contain a CSV file"
    );

    let mut reader = ReaderBuilder::new()
        .has_headers(false)
        .flexible(true)
        .from_reader(csv_bytes.as_slice());
    let mut bars = Vec::new();
    for (row_index, record) in reader.records().enumerate() {
        let record = record.with_context(|| format!("invalid CSV row {}", row_index + 1))?;
        let Some(first) = record.get(0) else {
            continue;
        };
        let first = first.trim_start_matches('\u{feff}').trim();
        if first.is_empty() || first.eq_ignore_ascii_case("open_time") {
            continue;
        }
        ensure!(
            record.len() >= 11,
            "CSV row {} has {} columns, expected at least 11",
            row_index + 1,
            record.len()
        );
        let open_ns = parse_timestamp_ns(
            record.get(0).unwrap_or_default(),
            "open_time",
            row_index + 1,
        )?;
        let close_ns = parse_timestamp_ns(
            record.get(6).unwrap_or_default(),
            "close_time",
            row_index + 1,
        )?;
        let ts_init_ns = open_ns
            .checked_add(interval_ns)
            .ok_or_else(|| anyhow!("bar close boundary overflow at CSV row {}", row_index + 1))?;
        ensure!(
            close_ns >= open_ns && close_ns <= ts_init_ns,
            "CSV row {} close_time {close_ns} outside bar range [{open_ns}, {ts_init_ns}]",
            row_index + 1
        );
        let open = parse_price(record.get(1), price_precision, "open", row_index + 1)?;
        let high = parse_price(record.get(2), price_precision, "high", row_index + 1)?;
        let low = parse_price(record.get(3), price_precision, "low", row_index + 1)?;
        let close = parse_price(record.get(4), price_precision, "close", row_index + 1)?;
        let volume = parse_quantity(record.get(5), size_precision, "volume", row_index + 1)?;
        let quote_volume = parse_decimal(record.get(7), "quote_volume", row_index + 1)?;
        let count = record
            .get(8)
            .unwrap_or_default()
            .trim()
            .parse::<u64>()
            .with_context(|| format!("invalid count at CSV row {}", row_index + 1))?;
        let taker_buy_base_volume =
            parse_decimal(record.get(9), "taker_buy_base_volume", row_index + 1)?;
        let taker_buy_quote_volume =
            parse_decimal(record.get(10), "taker_buy_quote_volume", row_index + 1)?;
        bars.push(BinanceBar::new(
            bar_type,
            open,
            high,
            low,
            close,
            volume,
            quote_volume,
            count,
            taker_buy_base_volume,
            taker_buy_quote_volume,
            UnixNanos::new(close_ns),
            UnixNanos::new(ts_init_ns),
        ));
    }
    Ok(bars)
}

/// Downloads, verifies, and parses one Binance daily Kline archive.
///
/// Returns `Ok(None)` when the requested archive does not exist (HTTP 404), allowing callers to
/// fall back to the adapter's REST kline request.
///
/// # Errors
///
/// Returns an error for invalid arguments, HTTP failures other than 404, checksum mismatches,
/// or malformed ZIP/CSV archive contents.
pub async fn download_kline_archive(
    product_type: BinanceProductType,
    bar_type: BarType,
    day: &str,
    price_precision: u8,
    size_precision: u8,
    proxy_url: Option<&str>,
    base_url: Option<&str>,
) -> anyhow::Result<Option<KlineArchive>> {
    let source_url = archive_url(product_type, bar_type, day, base_url)?;
    let checksum_url = format!("{source_url}.CHECKSUM");
    let client = HttpClient::builder()
        .maybe_proxy_url(proxy_url.map(ToOwned::to_owned))
        .timeout_secs(ARCHIVE_TIMEOUT_SECS)
        .max_response_bytes(ARCHIVE_MAX_RESPONSE_BYTES)
        .build()
        .map_err(|e| anyhow!("failed to build Binance archive HTTP client: {e}"))?;

    let response = get_with_retry(&client, &source_url).await?;
    let status = response.status.as_u16();
    if status == 404 {
        return Ok(None);
    }
    ensure!(
        response.status.is_success(),
        "Binance archive request failed with status {status}: {source_url}"
    );
    let raw_zip = response.body.to_vec();

    let checksum_response = get_with_retry(&client, &checksum_url).await?;
    let checksum_verified = if checksum_response.status.as_u16() == 404 {
        false
    } else {
        ensure!(
            checksum_response.status.is_success(),
            "Binance archive checksum request failed with status {}: {checksum_url}",
            checksum_response.status.as_u16()
        );
        let checksum_text = std::str::from_utf8(&checksum_response.body)
            .context("Binance archive checksum is not valid UTF-8")?;
        verify_checksum(&raw_zip, checksum_text)?;
        true
    };

    let bars = parse_kline_archive(&raw_zip, bar_type, price_precision, size_precision)?;
    Ok(Some(KlineArchive {
        source_url,
        checksum_url: Some(checksum_url),
        checksum_verified,
        raw_zip,
        bars,
    }))
}

/// Fetches a bounded kline window through the adapter's official REST client.
///
/// This is the fallback path when a daily public archive is unavailable or the requested day has
/// not closed yet. Spot responses are requested as JSON through [`BinanceRawSpotHttpClient`];
/// USD-M responses use [`BinanceRawFuturesHttpClient`]. The returned bars use the adapter's
/// close-time `ts_event` and close-boundary `ts_init` conventions.
///
/// # Errors
///
/// Returns an error for unsupported arguments, HTTP failures, or malformed kline payloads.
pub async fn download_kline_rest(
    product_type: BinanceProductType,
    bar_type: BarType,
    start_ms: i64,
    end_ms: i64,
    limit: Option<u32>,
    price_precision: u8,
    size_precision: u8,
    proxy_url: Option<&str>,
    api_base_url: Option<&str>,
) -> anyhow::Result<Vec<BinanceBar>> {
    validate_bar_type(bar_type)?;
    ensure!(
        start_ms >= 0 && end_ms > start_ms,
        "invalid REST kline range [{start_ms}, {end_ms})"
    );
    let interval = archive_interval(bar_type)?;
    let symbol = format_binance_symbol(&bar_type.instrument_id());
    ensure!(
        !symbol.is_empty()
            && symbol
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_'),
        "invalid Binance kline symbol '{symbol}'"
    );
    let interval_ns = get_bar_interval_ns(&bar_type).as_u64();
    let limit = limit.unwrap_or(match product_type {
        BinanceProductType::UsdM => 1500,
        _ => 1000,
    });
    ensure!(
        (1..=1500).contains(&limit),
        "Binance kline REST limit must be 1..=1500"
    );

    match product_type {
        BinanceProductType::Spot => {
            let client = BinanceRawSpotHttpClient::new_with_json_responses(
                BinanceEnvironment::Live,
                None,
                None,
                api_base_url.map(ToOwned::to_owned),
                Some(5000),
                Some(ARCHIVE_TIMEOUT_SECS),
                proxy_url.map(ToOwned::to_owned),
                true,
            )
            .map_err(|e| anyhow!("failed to build Binance Spot REST client: {e}"))?;
            let klines = client
                .klines(
                    &symbol,
                    &interval,
                    Some(start_ms),
                    Some(end_ms),
                    Some(limit),
                )
                .await
                .map_err(|e| anyhow!("Binance Spot kline request failed: {e}"))?;
            spot_klines_to_bars(
                &klines,
                bar_type,
                interval_ns,
                price_precision,
                size_precision,
            )
        }
        BinanceProductType::UsdM => {
            let client = BinanceRawFuturesHttpClient::new(
                BinanceProductType::UsdM,
                BinanceEnvironment::Live,
                None,
                None,
                api_base_url.map(ToOwned::to_owned),
                Some(5000),
                Some(ARCHIVE_TIMEOUT_SECS),
                proxy_url.map(ToOwned::to_owned),
            )
            .map_err(|e| anyhow!("failed to build Binance USD-M REST client: {e}"))?;
            let params = BinanceKlinesParams {
                symbol,
                interval,
                start_time: Some(start_ms),
                end_time: Some(end_ms),
                limit: Some(limit),
            };
            let klines = client
                .klines(&params)
                .await
                .map_err(|e| anyhow!("Binance USD-M kline request failed: {e}"))?;
            futures_klines_to_bars(
                &klines,
                bar_type,
                interval_ns,
                price_precision,
                size_precision,
            )
        }
        other => bail!("Binance kline REST does not support product type {other:?}"),
    }
}

fn spot_klines_to_bars(
    klines: &crate::spot::http::models::BinanceKlines,
    bar_type: BarType,
    interval_ns: u64,
    price_precision: u8,
    size_precision: u8,
) -> anyhow::Result<Vec<BinanceBar>> {
    let price_scale = u32::try_from(-i32::from(klines.price_exponent))
        .context("invalid Spot kline price exponent")?;
    let qty_scale = u32::try_from(-i32::from(klines.qty_exponent))
        .context("invalid Spot kline quantity exponent")?;
    let mut bars = Vec::with_capacity(klines.klines.len());
    for kline in &klines.klines {
        let open_ns = micros_to_ns(kline.open_time, "open_time")?;
        let close_ns = micros_to_ns(kline.close_time, "close_time")?;
        let open = spot_price(kline.open_price, price_scale, price_precision)?;
        let high = spot_price(kline.high_price, price_scale, price_precision)?;
        let low = spot_price(kline.low_price, price_scale, price_precision)?;
        let close = spot_price(kline.close_price, price_scale, price_precision)?;
        let volume_dec =
            Decimal::try_from_i128_with_scale(i128::from_le_bytes(kline.volume), qty_scale)
                .context("invalid Spot kline volume")?;
        let volume = Quantity::from_decimal_dp(volume_dec, size_precision)
            .map_err(|e| anyhow!("invalid Spot kline volume: {e}"))?;
        let quote_volume =
            Decimal::try_from_i128_with_scale(i128::from_le_bytes(kline.quote_volume), price_scale)
                .context("invalid Spot kline quote volume")?;
        let taker_buy_base_volume = Decimal::try_from_i128_with_scale(
            i128::from_le_bytes(kline.taker_buy_base_volume),
            qty_scale,
        )
        .context("invalid Spot kline taker buy base volume")?;
        let taker_buy_quote_volume = Decimal::try_from_i128_with_scale(
            i128::from_le_bytes(kline.taker_buy_quote_volume),
            price_scale,
        )
        .context("invalid Spot kline taker buy quote volume")?;
        let count = u64::try_from(kline.num_trades)
            .map_err(|_| anyhow!("invalid Spot kline trade count {}", kline.num_trades))?;
        bars.push(rest_bar(
            bar_type,
            open,
            high,
            low,
            close,
            volume,
            quote_volume,
            count,
            taker_buy_base_volume,
            taker_buy_quote_volume,
            open_ns,
            close_ns,
            interval_ns,
        )?);
    }
    Ok(bars)
}

fn spot_price(mantissa: i64, scale: u32, precision: u8) -> anyhow::Result<Price> {
    let decimal = Decimal::try_from_i128_with_scale(i128::from(mantissa), scale)
        .context("invalid Spot kline price mantissa")?;
    Price::from_decimal_dp(decimal, precision).map_err(|e| anyhow!("invalid Spot kline price: {e}"))
}

fn futures_klines_to_bars(
    klines: &[crate::futures::http::models::BinanceFuturesKline],
    bar_type: BarType,
    interval_ns: u64,
    price_precision: u8,
    size_precision: u8,
) -> anyhow::Result<Vec<BinanceBar>> {
    let mut bars = Vec::with_capacity(klines.len());
    for kline in klines {
        let open_ns = millis_to_ns(kline.open_time, "open_time")?;
        let close_ns = millis_to_ns(kline.close_time, "close_time")?;
        let open = parse_price_str(&kline.open, price_precision, "open")?;
        let high = parse_price_str(&kline.high, price_precision, "high")?;
        let low = parse_price_str(&kline.low, price_precision, "low")?;
        let close = parse_price_str(&kline.close, price_precision, "close")?;
        let volume_dec = parse_decimal_str(&kline.volume, "volume")?;
        let volume = Quantity::from_decimal_dp(volume_dec, size_precision)
            .map_err(|e| anyhow!("invalid USD-M kline volume: {e}"))?;
        let quote_volume = parse_decimal_str(&kline.quote_volume, "quote_volume")?;
        let taker_buy_base_volume =
            parse_decimal_str(&kline.taker_buy_base_volume, "taker_buy_base_volume")?;
        let taker_buy_quote_volume =
            parse_decimal_str(&kline.taker_buy_quote_volume, "taker_buy_quote_volume")?;
        let count = u64::try_from(kline.num_trades)
            .map_err(|_| anyhow!("invalid USD-M kline trade count {}", kline.num_trades))?;
        bars.push(rest_bar(
            bar_type,
            open,
            high,
            low,
            close,
            volume,
            quote_volume,
            count,
            taker_buy_base_volume,
            taker_buy_quote_volume,
            open_ns,
            close_ns,
            interval_ns,
        )?);
    }
    Ok(bars)
}

#[expect(clippy::too_many_arguments)]
fn rest_bar(
    bar_type: BarType,
    open: Price,
    high: Price,
    low: Price,
    close: Price,
    volume: Quantity,
    quote_volume: Decimal,
    count: u64,
    taker_buy_base_volume: Decimal,
    taker_buy_quote_volume: Decimal,
    open_ns: u64,
    close_ns: u64,
    interval_ns: u64,
) -> anyhow::Result<BinanceBar> {
    let ts_init_ns = open_ns
        .checked_add(interval_ns)
        .ok_or_else(|| anyhow!("REST kline close boundary overflow"))?;
    ensure!(
        close_ns >= open_ns && close_ns <= ts_init_ns,
        "REST kline close_time {close_ns} outside bar range [{open_ns}, {ts_init_ns}]"
    );
    Ok(BinanceBar::new(
        bar_type,
        open,
        high,
        low,
        close,
        volume,
        quote_volume,
        count,
        taker_buy_base_volume,
        taker_buy_quote_volume,
        UnixNanos::new(close_ns),
        UnixNanos::new(ts_init_ns),
    ))
}

fn micros_to_ns(value: i64, field: &str) -> anyhow::Result<u64> {
    let micros = u64::try_from(value).with_context(|| format!("negative {field}"))?;
    micros
        .checked_mul(1_000)
        .ok_or_else(|| anyhow!("{field} overflow"))
}

fn millis_to_ns(value: i64, field: &str) -> anyhow::Result<u64> {
    let millis = u64::try_from(value).with_context(|| format!("negative {field}"))?;
    millis
        .checked_mul(1_000_000)
        .ok_or_else(|| anyhow!("{field} overflow"))
}

fn parse_price_str(value: &str, precision: u8, field: &str) -> anyhow::Result<Price> {
    let decimal = parse_decimal_str(value, field)?;
    Price::from_decimal_dp(decimal, precision)
        .map_err(|e| anyhow!("invalid REST kline {field}: {e}"))
}

fn parse_decimal_str(value: &str, field: &str) -> anyhow::Result<Decimal> {
    Decimal::from_str(value.trim()).with_context(|| format!("invalid REST kline {field} '{value}'"))
}

fn archive_interval(bar_type: BarType) -> anyhow::Result<String> {
    validate_bar_type(bar_type)?;
    let spec = bar_type.spec();
    let step = spec.step.get();
    match spec.aggregation {
        BarAggregation::Second if step == 1 => Ok("1s".to_string()),
        BarAggregation::Second => bail!("Binance archives only support 1s second bars"),
        BarAggregation::Minute => Ok(format!("{step}m")),
        BarAggregation::Hour => Ok(format!("{step}h")),
        BarAggregation::Day if step == 1 => Ok("1d".to_string()),
        BarAggregation::Day => bail!("Binance archives only support 1d daily bars"),
        other => bail!("Binance archives do not support {other:?} bars"),
    }
}

fn validate_bar_type(bar_type: BarType) -> anyhow::Result<()> {
    let spec = bar_type.spec();
    ensure!(
        bar_type.aggregation_source() == nautilus_model::enums::AggregationSource::External,
        "Binance archive bars require EXTERNAL aggregation source"
    );
    ensure!(
        !matches!(spec.price_type, PriceType::Mark | PriceType::Index),
        "Binance archive trade klines do not support {} bars",
        spec.price_type
    );
    Ok(())
}

async fn get_with_retry(client: &HttpClient, url: &str) -> anyhow::Result<HttpResponse> {
    for attempt in 0..ARCHIVE_MAX_ATTEMPTS {
        match client
            .get(
                url.to_string(),
                None,
                None,
                Some(ARCHIVE_TIMEOUT_SECS),
                None,
            )
            .await
        {
            Ok(response)
                if ARCHIVE_RETRY_STATUSES.contains(&response.status.as_u16())
                    && attempt + 1 < ARCHIVE_MAX_ATTEMPTS =>
            {
                tokio::time::sleep(retry_delay(attempt)).await;
            }
            Ok(response) => return Ok(response),
            Err(error) if attempt + 1 < ARCHIVE_MAX_ATTEMPTS => {
                log::warn!("Binance archive request failed, retrying: {error}");
                tokio::time::sleep(retry_delay(attempt)).await;
            }
            Err(error) => return Err(anyhow!("Binance archive request failed: {error}")),
        }
    }
    Err(anyhow!("Binance archive request failed after retries"))
}

fn retry_delay(attempt: usize) -> Duration {
    Duration::from_millis(500 * (1_u64 << attempt))
}

fn verify_checksum(data: &[u8], checksum_text: &str) -> anyhow::Result<()> {
    let expected = checksum_text
        .split_whitespace()
        .next()
        .ok_or_else(|| anyhow!("Binance archive checksum file is empty"))?;
    ensure!(
        expected.len() == 64 && expected.bytes().all(|b| b.is_ascii_hexdigit()),
        "invalid Binance archive checksum '{expected}'"
    );
    let actual = digest::digest(&digest::SHA256, data);
    let actual_hex = hex_encode(actual.as_ref());
    ensure!(
        actual_hex.eq_ignore_ascii_case(expected),
        "Binance archive checksum mismatch: expected {expected}, actual {actual_hex}"
    );
    Ok(())
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        output.push(char::from(HEX[(byte >> 4) as usize]));
        output.push(char::from(HEX[(byte & 0x0f) as usize]));
    }
    output
}

fn parse_timestamp_ns(value: &str, field: &str, row: usize) -> anyhow::Result<u64> {
    let raw = value
        .trim()
        .parse::<u64>()
        .with_context(|| format!("invalid {field} at CSV row {row}"))?;
    let multiplier = if raw >= MICROSECOND_TIMESTAMP_THRESHOLD {
        1_000_u64
    } else {
        1_000_000_u64
    };
    raw.checked_mul(multiplier)
        .ok_or_else(|| anyhow!("{field} overflow at CSV row {row}"))
}

fn parse_decimal(value: Option<&str>, field: &str, row: usize) -> anyhow::Result<Decimal> {
    let text = value
        .ok_or_else(|| anyhow!("missing {field} at CSV row {row}"))?
        .trim();
    Decimal::from_str(text).with_context(|| format!("invalid {field} '{text}' at CSV row {row}"))
}

fn parse_price(
    value: Option<&str>,
    precision: u8,
    field: &str,
    row: usize,
) -> anyhow::Result<Price> {
    let decimal = parse_decimal(value, field, row)?;
    Price::from_decimal_dp(decimal, precision)
        .map_err(|e| anyhow!("invalid {field} price at CSV row {row}: {e}"))
}

fn parse_quantity(
    value: Option<&str>,
    precision: u8,
    field: &str,
    row: usize,
) -> anyhow::Result<Quantity> {
    let decimal = parse_decimal(value, field, row)?;
    Quantity::from_decimal_dp(decimal, precision)
        .map_err(|e| anyhow!("invalid {field} quantity at CSV row {row}: {e}"))
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use axum::{Router, http::StatusCode, routing::get};
    use nautilus_model::identifiers::InstrumentId;
    use rstest::rstest;
    use zip::{CompressionMethod, ZipWriter, write::SimpleFileOptions};

    use super::*;

    fn bar_type(value: &str) -> BarType {
        BarType::from_str(value).unwrap()
    }

    fn build_zip(entries: &[(&str, &[u8])]) -> Vec<u8> {
        let mut writer = ZipWriter::new(Cursor::new(Vec::new()));
        let options = SimpleFileOptions::default().compression_method(CompressionMethod::Deflated);
        for (name, content) in entries {
            writer.start_file(*name, options).unwrap();
            writer.write_all(content).unwrap();
        }
        writer.finish().unwrap().into_inner()
    }

    fn sample_csv(header: bool) -> String {
        let mut csv = String::new();
        if header {
            csv.push_str("\u{feff}open_time,open,high,low,close,volume,close_time,quote_volume,count,taker_buy_base_volume,taker_buy_quote_volume,ignore\n");
        }
        csv.push_str(
            "1735689600000000,93576.00000000,93610.93000000,93537.50000000,93610.93000000,8.21827000,1735689659999999,768978.75522470,2631,3.95157000,369757.32652890,0\n",
        );
        csv.push_str("1735689660000000,93610.93000000,93652.00000000,93606.20000000,93652.00000000,12.14029000,1735689719999999,1136550.56817500,1273,4.08887000,382791.50017200,0\n");
        csv
    }

    #[rstest]
    #[case(
        BinanceProductType::Spot,
        "BTCUSDT.BINANCE-1-MINUTE-LAST-EXTERNAL",
        "spot/daily/klines/BTCUSDT/1m/BTCUSDT-1m-2025-01-01.zip"
    )]
    #[case(
        BinanceProductType::UsdM,
        "BTCUSDT-PERP.BINANCE-5-MINUTE-LAST-EXTERNAL",
        "futures/um/daily/klines/BTCUSDT/5m/BTCUSDT-5m-2025-01-01.zip"
    )]
    #[case(
        BinanceProductType::Spot,
        "ETHUSDT.BINANCE-1-SECOND-LAST-EXTERNAL",
        "spot/daily/klines/ETHUSDT/1s/ETHUSDT-1s-2025-01-01.zip"
    )]
    fn test_archive_url(
        #[case] product_type: BinanceProductType,
        #[case] bar_type_str: &str,
        #[case] expected_path: &str,
    ) {
        let url = archive_url(product_type, bar_type(bar_type_str), "2025-01-01", None).unwrap();
        assert_eq!(
            url,
            format!("{BINANCE_ARCHIVE_BASE_URL}/data/{expected_path}")
        );
    }

    #[test]
    fn test_archive_url_rejects_usdm_one_second() {
        let result = archive_url(
            BinanceProductType::UsdM,
            bar_type("BTCUSDT-PERP.BINANCE-1-SECOND-LAST-EXTERNAL"),
            "2025-01-01",
            None,
        );
        assert!(result.is_err());
    }

    #[test]
    fn test_parse_kline_archive_with_header_bom_and_microseconds() {
        let csv = sample_csv(true);
        let zip = build_zip(&[("BTCUSDT-1m-2025-01-01.csv", csv.as_bytes())]);
        let bars = parse_kline_archive(
            &zip,
            bar_type("BTCUSDT.BINANCE-1-MINUTE-LAST-EXTERNAL"),
            2,
            8,
        )
        .unwrap();
        assert_eq!(bars.len(), 2);
        let bar = &bars[0];
        assert_eq!(
            bar.bar_type,
            bar_type("BTCUSDT.BINANCE-1-MINUTE-LAST-EXTERNAL")
        );
        assert_eq!(bar.open, Price::from("93576.00"));
        assert_eq!(bar.high, Price::from("93610.93"));
        assert_eq!(bar.low, Price::from("93537.50"));
        assert_eq!(bar.close, Price::from("93610.93"));
        assert_eq!(bar.volume, Quantity::from("8.21827000"));
        assert_eq!(
            bar.quote_volume,
            Decimal::from_str("768978.75522470").unwrap()
        );
        assert_eq!(bar.count, 2631);
        assert_eq!(
            bar.taker_buy_base_volume,
            Decimal::from_str("3.95157000").unwrap()
        );
        assert_eq!(
            bar.taker_buy_quote_volume,
            Decimal::from_str("369757.32652890").unwrap()
        );
        assert_eq!(bar.ts_event.as_u64(), 1_735_689_659_999_999_000);
        assert_eq!(bar.ts_init.as_u64(), 1_735_689_660_000_000_000);
    }

    #[test]
    fn test_parse_kline_archive_millisecond_timestamps_without_header() {
        let csv = "1735689600000,93576.00,93610.93,93537.50,93610.93,8.21827000,1735689659999,768978.75522470,2631,3.95157000,369757.32652890,0\n";
        let zip = build_zip(&[("BTCUSDT-1m-2025-01-01.csv", csv.as_bytes())]);
        let bars = parse_kline_archive(
            &zip,
            bar_type("BTCUSDT.BINANCE-1-MINUTE-LAST-EXTERNAL"),
            2,
            8,
        )
        .unwrap();
        assert_eq!(bars.len(), 1);
        assert_eq!(bars[0].ts_event.as_u64(), 1_735_689_659_999_000_000);
        assert_eq!(bars[0].ts_init.as_u64(), 1_735_689_660_000_000_000);
    }

    #[test]
    fn test_parse_kline_archive_rejects_missing_csv() {
        let zip = build_zip(&[("README.txt", b"no csv")]);
        let error = parse_kline_archive(
            &zip,
            bar_type("BTCUSDT.BINANCE-1-MINUTE-LAST-EXTERNAL"),
            2,
            8,
        )
        .unwrap_err();
        assert!(error.to_string().contains("does not contain a CSV"));
    }

    #[test]
    fn test_verify_checksum() {
        let zip = build_zip(&[("a.csv", b"x")]);
        let checksum = digest::digest(&digest::SHA256, &zip);
        let text = format!("{}  a.zip\n", hex_encode(checksum.as_ref()));
        verify_checksum(&zip, &text).unwrap();
        assert!(verify_checksum(&zip, "00").is_err());
    }

    #[tokio::test]
    async fn test_download_kline_archive_with_checksum_and_404() {
        let csv = sample_csv(false);
        let zip = build_zip(&[("BTCUSDT-1m-2025-01-01.csv", csv.as_bytes())]);
        let checksum = format!(
            "{}  BTCUSDT-1m-2025-01-01.zip\n",
            hex_encode(digest::digest(&digest::SHA256, &zip).as_ref())
        );
        let app = Router::new()
            .route(
                "/data/spot/daily/klines/BTCUSDT/1m/BTCUSDT-1m-2025-01-01.zip",
                get({
                    let zip = zip.clone();
                    move || async move { (StatusCode::OK, zip.clone()) }
                }),
            )
            .route(
                "/data/spot/daily/klines/BTCUSDT/1m/BTCUSDT-1m-2025-01-01.zip.CHECKSUM",
                get({
                    let checksum = checksum.clone();
                    move || async move { (StatusCode::OK, checksum.clone()) }
                }),
            )
            .route(
                "/data/spot/daily/klines/ETHUSDT/1m/ETHUSDT-1m-2025-01-01.zip",
                get(|| async { (StatusCode::NOT_FOUND, String::new()) }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let result = download_kline_archive(
            BinanceProductType::Spot,
            bar_type("BTCUSDT.BINANCE-1-MINUTE-LAST-EXTERNAL"),
            "2025-01-01",
            2,
            8,
            None,
            Some(&format!("http://{addr}")),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(result.checksum_verified);
        assert_eq!(result.bars.len(), 2);
        assert_eq!(result.raw_zip, zip);

        let missing = download_kline_archive(
            BinanceProductType::Spot,
            bar_type("ETHUSDT.BINANCE-1-MINUTE-LAST-EXTERNAL"),
            "2025-01-01",
            2,
            8,
            None,
            Some(&format!("http://{addr}")),
        )
        .await
        .unwrap();
        assert!(missing.is_none());
        server.abort();
    }

    #[test]
    fn test_format_binance_symbol_used_for_bar_type() {
        assert_eq!(
            format_binance_symbol(&InstrumentId::from("BTCUSDT-PERP.BINANCE")),
            "BTCUSDT"
        );
    }
}
