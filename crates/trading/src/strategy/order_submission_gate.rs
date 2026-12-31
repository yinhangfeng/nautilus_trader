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

//! Strategy-level order submission gate.
//!
//! The default `Live` mode is unrestricted and preserves existing behavior. `Prepare`
//! mode rejects every order-mutating call (`submit_*`, `modify_*`, `close_*`, and
//! market exit) before any order state or command is created while still allowing
//! cancels and queries. `Authorized` mode additionally requires every affected
//! client order ID to have been explicitly authorized on this strategy instance.

use ahash::AHashSet;
use anyhow::bail;
use nautilus_model::identifiers::ClientOrderId;

use crate::strategy::{Strategy, StrategyNative};

/// Maximum number of client order IDs that can be authorized at once.
pub const MAX_AUTHORIZED_ORDER_SUBMISSIONS: usize = 10_000;

/// Order submission policy for a strategy instance.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum OrderSubmissionGateMode {
    /// Normal operation; order mutations are passed through unchanged.
    #[default]
    Live,
    /// Preparation mode; every order-mutating call is rejected.
    Prepare,
    /// Authorized mode; only explicitly authorized client order IDs may mutate orders.
    Authorized,
}

impl OrderSubmissionGateMode {
    /// Returns the stable lowercase name of this mode.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Live => "live",
            Self::Prepare => "prepare",
            Self::Authorized => "authorized",
        }
    }

    /// Parses a mode name (case-insensitive).
    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "live" => Some(Self::Live),
            "prepare" => Some(Self::Prepare),
            "authorized" => Some(Self::Authorized),
            _ => None,
        }
    }
}

/// Per-strategy order submission gate.
#[derive(Clone, Debug, Default)]
pub struct OrderSubmissionGate {
    mode: OrderSubmissionGateMode,
    authorized: AHashSet<ClientOrderId>,
}

impl OrderSubmissionGate {
    /// Returns the current gate mode.
    #[must_use]
    pub const fn mode(&self) -> OrderSubmissionGateMode {
        self.mode
    }

    /// Sets the gate mode. Switching away from `Authorized` clears all authorizations.
    pub fn set_mode(&mut self, mode: OrderSubmissionGateMode) {
        if mode != OrderSubmissionGateMode::Authorized {
            self.authorized.clear();
        }
        self.mode = mode;
    }

    /// Authorizes a client order ID for `Authorized` mode.
    ///
    /// # Errors
    ///
    /// Returns an error if the authorization table is full.
    pub fn authorize(&mut self, client_order_id: ClientOrderId) -> anyhow::Result<()> {
        if !self.authorized.contains(&client_order_id)
            && self.authorized.len() >= MAX_AUTHORIZED_ORDER_SUBMISSIONS
        {
            bail!(
                "order_submission_gate_authorization_limit: maximum {MAX_AUTHORIZED_ORDER_SUBMISSIONS} authorized client order IDs"
            );
        }
        self.authorized.insert(client_order_id);
        Ok(())
    }

    /// Revokes a previously authorized client order ID.
    pub fn revoke(&mut self, client_order_id: &ClientOrderId) -> bool {
        self.authorized.remove(client_order_id)
    }

    /// Clears every authorized client order ID.
    pub fn clear_authorized(&mut self) {
        self.authorized.clear();
    }

    /// Returns whether `client_order_id` is currently authorized.
    #[must_use]
    pub fn is_authorized(&self, client_order_id: &ClientOrderId) -> bool {
        self.authorized.contains(client_order_id)
    }

    /// Checks one order mutation targeting `client_order_id`.
    ///
    /// # Errors
    ///
    /// Returns an error with an `order_submission_denied:` prefix when the gate rejects it.
    pub fn check_order(&self, operation: &str, client_order_id: &ClientOrderId) -> anyhow::Result<()> {
        match self.mode {
            OrderSubmissionGateMode::Live => Ok(()),
            OrderSubmissionGateMode::Prepare => bail!(
                "order_submission_denied: {operation} blocked in prepare mode for client_order_id {client_order_id}"
            ),
            OrderSubmissionGateMode::Authorized => {
                if self.authorized.contains(client_order_id) {
                    Ok(())
                } else {
                    bail!(
                        "order_submission_denied: {operation} blocked in authorized mode for unauthorized client_order_id {client_order_id}"
                    )
                }
            }
        }
    }

    /// Checks a batch of order mutations.
    ///
    /// # Errors
    ///
    /// Returns an error with an `order_submission_denied:` prefix when the gate rejects the batch.
    pub fn check_orders(
        &self,
        operation: &str,
        client_order_ids: &[ClientOrderId],
    ) -> anyhow::Result<()> {
        match self.mode {
            OrderSubmissionGateMode::Live => Ok(()),
            OrderSubmissionGateMode::Prepare => bail!(
                "order_submission_denied: {operation} blocked in prepare mode"
            ),
            OrderSubmissionGateMode::Authorized => {
                for client_order_id in client_order_ids {
                    if !self.authorized.contains(client_order_id) {
                        bail!(
                            "order_submission_denied: {operation} blocked in authorized mode for unauthorized client_order_id {client_order_id}"
                        );
                    }
                }
                Ok(())
            }
        }
    }

    /// Checks an order mutation that creates a new client order ID internally.
    ///
    /// # Errors
    ///
    /// Returns an error with an `order_submission_denied:` prefix unless the gate is in `Live` mode.
    pub fn check_internal_order(&self, operation: &str) -> anyhow::Result<()> {
        match self.mode {
            OrderSubmissionGateMode::Live => Ok(()),
            OrderSubmissionGateMode::Prepare => bail!(
                "order_submission_denied: {operation} blocked in prepare mode"
            ),
            OrderSubmissionGateMode::Authorized => bail!(
                "order_submission_denied: {operation} blocked in authorized mode because it creates an internally generated client_order_id"
            ),
        }
    }
}

/// Binding trait exposing the order submission gate through the strategy facade.
pub trait StrategyOrderSubmissionGateBinding {
    fn binding_order_submission_gate_mode(&self) -> OrderSubmissionGateMode;
    fn binding_set_order_submission_gate_mode(
        &mut self,
        mode: OrderSubmissionGateMode,
    ) -> anyhow::Result<()>;
    fn binding_authorize_order_submission(
        &mut self,
        client_order_id: ClientOrderId,
    ) -> anyhow::Result<()>;
    fn binding_revoke_order_submission(&mut self, client_order_id: ClientOrderId) -> bool;
    fn binding_clear_order_submissions(&mut self);
    fn binding_is_order_submission_authorized(&self, client_order_id: ClientOrderId) -> bool;
}

impl<T> StrategyOrderSubmissionGateBinding for T
where
    T: Strategy + StrategyNative + ?Sized,
{
    fn binding_order_submission_gate_mode(&self) -> OrderSubmissionGateMode {
        StrategyNative::strategy_core(self)
            .order_submission_gate
            .mode()
    }

    fn binding_set_order_submission_gate_mode(
        &mut self,
        mode: OrderSubmissionGateMode,
    ) -> anyhow::Result<()> {
        StrategyNative::strategy_core_mut(self)
            .order_submission_gate
            .set_mode(mode);
        Ok(())
    }

    fn binding_authorize_order_submission(
        &mut self,
        client_order_id: ClientOrderId,
    ) -> anyhow::Result<()> {
        StrategyNative::strategy_core_mut(self)
            .order_submission_gate
            .authorize(client_order_id)
    }

    fn binding_revoke_order_submission(&mut self, client_order_id: ClientOrderId) -> bool {
        StrategyNative::strategy_core_mut(self)
            .order_submission_gate
            .revoke(&client_order_id)
    }

    fn binding_clear_order_submissions(&mut self) {
        StrategyNative::strategy_core_mut(self)
            .order_submission_gate
            .clear_authorized();
    }

    fn binding_is_order_submission_authorized(&self, client_order_id: ClientOrderId) -> bool {
        StrategyNative::strategy_core(self)
            .order_submission_gate
            .is_authorized(&client_order_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cid(value: &str) -> ClientOrderId {
        ClientOrderId::from(value)
    }

    #[test]
    fn live_mode_allows_all_order_mutations() {
        let gate = OrderSubmissionGate::default();
        let order_id = cid("O-LIVE-1");
        assert_eq!(gate.mode(), OrderSubmissionGateMode::Live);
        assert!(gate.check_order("submit_order", &order_id).is_ok());
        assert!(gate.check_orders("submit_order_list", &[order_id]).is_ok());
        assert!(gate.check_internal_order("close_position").is_ok());
    }

    #[test]
    fn prepare_mode_denies_every_mutation_with_stable_prefix() {
        let mut gate = OrderSubmissionGate::default();
        gate.set_mode(OrderSubmissionGateMode::Prepare);
        let order_id = cid("O-PREP-1");
        let error = gate.check_order("submit_order", &order_id).unwrap_err();
        assert!(error.to_string().starts_with("order_submission_denied:"));
        let error = gate.check_orders("modify_orders", &[order_id]).unwrap_err();
        assert!(error.to_string().starts_with("order_submission_denied:"));
        let error = gate.check_internal_order("close_position").unwrap_err();
        assert!(error.to_string().starts_with("order_submission_denied:"));
    }

    #[test]
    fn authorized_mode_requires_explicit_ids_and_clears_on_mode_change() {
        let mut gate = OrderSubmissionGate::default();
        gate.set_mode(OrderSubmissionGateMode::Authorized);
        let order_id = cid("O-AUTH-1");
        assert!(gate.check_order("submit_order", &order_id).is_err());
        gate.authorize(order_id).unwrap();
        assert!(gate.check_order("submit_order", &order_id).is_ok());
        assert!(gate.check_orders("submit_order_list", &[order_id]).is_ok());
        assert!(gate.check_order("modify_order", &cid("O-AUTH-2")).is_err());
        assert!(gate.check_internal_order("close_position").is_err());
        assert!(gate.is_authorized(&order_id));
        assert!(gate.revoke(&order_id));
        assert!(gate.check_order("submit_order", &order_id).is_err());
        gate.authorize(order_id).unwrap();
        gate.set_mode(OrderSubmissionGateMode::Live);
        assert!(!gate.is_authorized(&order_id));
        assert!(gate.check_order("submit_order", &order_id).is_ok());
    }

    #[test]
    fn mode_parse_is_case_insensitive_and_rejects_unknown() {
        assert_eq!(
            OrderSubmissionGateMode::parse(" LIVE "),
            Some(OrderSubmissionGateMode::Live)
        );
        assert_eq!(
            OrderSubmissionGateMode::parse("Prepare"),
            Some(OrderSubmissionGateMode::Prepare)
        );
        assert_eq!(
            OrderSubmissionGateMode::parse("AUTHORIZED"),
            Some(OrderSubmissionGateMode::Authorized)
        );
        assert_eq!(OrderSubmissionGateMode::parse("bypass"), None);
    }
}
