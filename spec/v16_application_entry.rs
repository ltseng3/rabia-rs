//! Verification entry for the same V16b application that Cargo executes.
#[path = "../src/application_order.rs"]
mod application_order;
#[path = "../src/application_slot.rs"]
mod application_slot;
#[path = "../src/batch_id.rs"]
mod batch_id;
#[path = "../src/kv.rs"]
mod kv;
#[path = "../src/payload.rs"]
mod payload;
mod v16_application_model;
#[path = "../src/v16_index.rs"]
mod v16_index;
#[path = "../src/v16_limits.rs"]
mod v16_limits;
#[path = "../src/v16_prefix.rs"]
mod v16_prefix;

#[path = "../src/v16_application.rs"]
mod v16_application;
