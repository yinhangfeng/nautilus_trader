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

use std::str::FromStr;

use nautilus_common::live::get_runtime;
use nautilus_core::python::to_pyvalue_err;
use nautilus_model::data::BarType;
use pyo3::{
    IntoPyObjectExt,
    prelude::*,
    types::{PyBytes, PyDict, PyList},
};

use crate::{
    archive::{download_kline_archive, download_kline_rest},
    common::enums::BinanceProductType,
};

/// Loads one Binance daily Kline archive for the Python async facade.
///
/// The public `load_binance_kline_archive` coroutine runs this blocking boundary in a Python
/// worker thread. Returns `None` for a missing archive (HTTP 404); otherwise returns a dictionary
/// with `source_url`, `checksum_url`, `checksum_verified`, `raw_zip`, and `bars`.
///
/// # Errors
///
/// Returns an error for an invalid bar type/day, download or checksum failure, or malformed
/// ZIP/CSV archive contents.
#[pyfunction]
#[pyo3(name = "_load_binance_kline_archive", signature = (product_type, bar_type, day, price_precision, size_precision, proxy_url = None, base_url = None))]
pub(super) fn py_load_binance_kline_archive(
    py: Python<'_>,
    product_type: BinanceProductType,
    bar_type: &str,
    day: &str,
    price_precision: u8,
    size_precision: u8,
    proxy_url: Option<String>,
    base_url: Option<String>,
) -> PyResult<Option<Py<PyAny>>> {
    let parsed_bar_type = BarType::from_str(bar_type)
        .map_err(|e| to_pyvalue_err(format!("invalid bar_type: {e}")))?;
    let day = day.to_owned();
    let archive = py
        .detach(|| {
            get_runtime().block_on(async move {
                download_kline_archive(
                    product_type,
                    parsed_bar_type,
                    &day,
                    price_precision,
                    size_precision,
                    proxy_url.as_deref(),
                    base_url.as_deref(),
                )
                .await
            })
        })
        .map_err(to_pyvalue_err)?;
    let Some(archive) = archive else {
        return Ok(None);
    };

    let dict = PyDict::new(py);
    dict.set_item("source_url", archive.source_url)?;
    dict.set_item("checksum_url", archive.checksum_url)?;
    dict.set_item("checksum_verified", archive.checksum_verified)?;
    dict.set_item("raw_zip", PyBytes::new(py, &archive.raw_zip))?;
    let bars = archive
        .bars
        .into_iter()
        .map(|bar| bar.into_py_any(py))
        .collect::<PyResult<Vec<_>>>()?;
    dict.set_item("bars", PyList::new(py, bars)?)?;
    Ok(Some(dict.into_any().unbind()))
}

/// Fetches Binance klines through the adapter's official REST client for the Python facade.
///
/// The public `load_binance_kline_rest` coroutine runs this blocking boundary in a Python worker
/// thread and returns a list of `BinanceBar`.
///
/// # Errors
///
/// Returns an error for invalid arguments, HTTP failures, or malformed kline payloads.
#[pyfunction]
#[pyo3(name = "_load_binance_kline_rest", signature = (product_type, bar_type, start_ms, end_ms, limit, price_precision, size_precision, proxy_url = None, api_base_url = None))]
#[expect(clippy::too_many_arguments)]
pub(super) fn py_load_binance_kline_rest(
    py: Python<'_>,
    product_type: BinanceProductType,
    bar_type: &str,
    start_ms: i64,
    end_ms: i64,
    limit: Option<u32>,
    price_precision: u8,
    size_precision: u8,
    proxy_url: Option<String>,
    api_base_url: Option<String>,
) -> PyResult<Vec<Py<PyAny>>> {
    let parsed_bar_type = BarType::from_str(bar_type)
        .map_err(|e| to_pyvalue_err(format!("invalid bar_type: {e}")))?;
    let bars = py
        .detach(|| {
            get_runtime().block_on(async move {
                download_kline_rest(
                    product_type,
                    parsed_bar_type,
                    start_ms,
                    end_ms,
                    limit,
                    price_precision,
                    size_precision,
                    proxy_url.as_deref(),
                    api_base_url.as_deref(),
                )
                .await
            })
        })
        .map_err(to_pyvalue_err)?;
    bars.into_iter()
        .map(|bar| bar.into_py_any(py))
        .collect::<PyResult<Vec<_>>>()
}
