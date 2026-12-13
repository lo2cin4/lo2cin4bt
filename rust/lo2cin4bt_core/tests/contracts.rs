//! One integration target for contracts sharing fixtures. Dependent cases
//! are child modules of the fixture owner, so test bodies compile and run once.

#[path = "common/perpetual_execution_contract.rs"]
mod perpetual_execution_contract;
#[path = "common/perpetual_input_timeline.rs"]
mod perpetual_input_timeline;
#[path = "common/perpetual_order_lifecycle.rs"]
mod perpetual_order_lifecycle;
#[path = "common/perpetual_strategy_clock.rs"]
mod perpetual_strategy_clock;
#[path = "common/position_target_bridge.rs"]
mod position_target_bridge;
#[path = "common/v230_cash_open_quote_evidence.rs"]
mod v230_cash_open_quote_evidence;
#[path = "common/v230_phase2_atomic_ingress_request.rs"]
mod v230_phase2_atomic_ingress_request;
#[path = "common/v230_phase2_python_connector_ingress.rs"]
mod v230_phase2_python_connector_ingress;
#[path = "common/v230_phase4_source_domain_computed_fields_red.rs"]
mod v230_phase4_source_domain_computed_fields_red;
