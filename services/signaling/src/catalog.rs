//! Room and track catalog management.

pub(crate) mod catalog_api;
pub(crate) mod catalog_service;
mod room_registry;
mod room_revision_persistence;

pub(crate) use room_registry::CatalogSnapshot;
