//! Room and track catalog management.

mod api;
mod persistence;
mod registry;
mod service;

pub(crate) use api::room_catalog;
pub(crate) use registry::{CatalogCounts, CatalogSnapshot, MAX_ROOMS};
pub(crate) use service::CatalogService;
