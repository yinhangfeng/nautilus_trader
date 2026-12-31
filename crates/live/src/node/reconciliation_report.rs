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

//! Typed reconciliation report snapshots published by the live node.

use serde::Serialize;

/// Snapshot of a completed reconciliation pass.
///
/// The report is delivered through the bounded node-level callback queue before the node
/// becomes ready during startup reconciliation, and after runtime reconciliation checks.
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(module = "nautilus_trader.live")
)]
#[cfg_attr(
    feature = "python",
    pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.live")
)]
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct ReconciliationReport {
    /// Monotonic node-level report generation, starting at 1.
    pub generation: u64,
    /// Reconciliation phase, e.g. `startup_mass_status`, `startup_complete`, `runtime_open_orders`.
    pub phase: String,
    /// Reconciliation outcome, `ok` or `failed`.
    pub status: String,
    /// Event timestamp in UNIX nanoseconds.
    pub ts_event: u64,
    /// Initialization timestamp in UNIX nanoseconds.
    pub ts_init: u64,
    /// Execution client ID, when scoped to one client.
    pub client_id: Option<String>,
    /// Venue, when scoped to one client.
    pub venue: Option<String>,
    /// Account ID, when scoped to one client.
    pub account_id: Option<String>,
    /// Number of order status reports processed.
    pub orders_total: usize,
    /// Number of fill reports processed.
    pub fills_total: usize,
    /// Number of position status reports processed.
    pub positions_total: usize,
    /// Number of execution events applied by reconciliation.
    pub applied_events: usize,
    /// Number of external orders registered with execution clients.
    pub external_orders_registered: usize,
    /// Unresolved position diagnostics.
    pub unresolved_positions: Vec<String>,
    /// Rejected reconciliation actions or diagnostics.
    pub rejected_actions: Vec<String>,
}

#[cfg(feature = "python")]
#[pyo3_stub_gen::derive::gen_stub_pymethods]
#[pyo3::pymethods]
impl ReconciliationReport {
    #[getter]
    fn generation(&self) -> u64 {
        self.generation
    }

    #[getter]
    fn phase(&self) -> String {
        self.phase.clone()
    }

    #[getter]
    fn status(&self) -> String {
        self.status.clone()
    }

    #[getter]
    fn ts_event(&self) -> u64 {
        self.ts_event
    }

    #[getter]
    fn ts_init(&self) -> u64 {
        self.ts_init
    }

    #[getter]
    fn client_id(&self) -> Option<String> {
        self.client_id.clone()
    }

    #[getter]
    fn venue(&self) -> Option<String> {
        self.venue.clone()
    }

    #[getter]
    fn account_id(&self) -> Option<String> {
        self.account_id.clone()
    }

    #[getter]
    fn orders_total(&self) -> usize {
        self.orders_total
    }

    #[getter]
    fn fills_total(&self) -> usize {
        self.fills_total
    }

    #[getter]
    fn positions_total(&self) -> usize {
        self.positions_total
    }

    #[getter]
    fn applied_events(&self) -> usize {
        self.applied_events
    }

    #[getter]
    fn external_orders_registered(&self) -> usize {
        self.external_orders_registered
    }

    #[getter]
    fn unresolved_positions(&self) -> Vec<String> {
        self.unresolved_positions.clone()
    }

    #[getter]
    fn rejected_actions(&self) -> Vec<String> {
        self.rejected_actions.clone()
    }

    /// Returns the report as a plain Python dictionary.
    fn to_dict(&self, py: pyo3::Python<'_>) -> pyo3::PyResult<pyo3::Py<pyo3::types::PyDict>> {
        use pyo3::types::{PyDict, PyDictMethods, PyList};

        let dict = PyDict::new(py);
        dict.set_item("schema", "nautilus.live.reconciliation_report/v1")?;
        dict.set_item("generation", self.generation)?;
        dict.set_item("phase", &self.phase)?;
        dict.set_item("status", &self.status)?;
        dict.set_item("ts_event", self.ts_event)?;
        dict.set_item("ts_init", self.ts_init)?;
        dict.set_item("client_id", &self.client_id)?;
        dict.set_item("venue", &self.venue)?;
        dict.set_item("account_id", &self.account_id)?;
        dict.set_item("orders_total", self.orders_total)?;
        dict.set_item("fills_total", self.fills_total)?;
        dict.set_item("positions_total", self.positions_total)?;
        dict.set_item("applied_events", self.applied_events)?;
        dict.set_item(
            "external_orders_registered",
            self.external_orders_registered,
        )?;
        dict.set_item(
            "unresolved_positions",
            PyList::new(py, &self.unresolved_positions)?,
        )?;
        dict.set_item(
            "rejected_actions",
            PyList::new(py, &self.rejected_actions)?,
        )?;
        Ok(dict.unbind())
    }

    /// Returns the report serialized as JSON.
    fn as_json(&self) -> pyo3::PyResult<String> {
        serde_json::to_string(self)
            .map_err(|e| pyo3::exceptions::PyRuntimeError::new_err(e.to_string()))
    }

    fn __repr__(&self) -> String {
        format!(
            "ReconciliationReport(generation={}, phase={}, status={}, orders_total={}, positions_total={}, applied_events={}, unresolved={})",
            self.generation,
            self.phase,
            self.status,
            self.orders_total,
            self.positions_total,
            self.applied_events,
            self.unresolved_positions.len()
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn report_serializes_with_stable_field_names() {
        let report = ReconciliationReport {
            generation: 1,
            phase: "startup_complete".to_string(),
            status: "ok".to_string(),
            ts_event: 10,
            ts_init: 11,
            orders_total: 2,
            fills_total: 3,
            positions_total: 4,
            applied_events: 5,
            external_orders_registered: 1,
            unresolved_positions: vec!["position-1".to_string()],
            ..Default::default()
        };
        let value = serde_json::to_value(&report).unwrap();
        assert_eq!(value["generation"], 1);
        assert_eq!(value["phase"], "startup_complete");
        assert_eq!(value["status"], "ok");
        assert_eq!(value["orders_total"], 2);
        assert_eq!(value["fills_total"], 3);
        assert_eq!(value["positions_total"], 4);
        assert_eq!(value["applied_events"], 5);
        assert_eq!(value["external_orders_registered"], 1);
        assert_eq!(value["unresolved_positions"][0], "position-1");
    }
}
