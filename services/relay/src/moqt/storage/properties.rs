use super::Stored;
use moqcast_transport::moqt::{self as wire, group_order, property};
use std::{collections::HashSet, time::Duration};

pub(in crate::moqt) fn property_value(properties: &[wire::Property], kind: u64) -> Option<u64> {
    for property in properties {
        match (property.kind, &property.value) {
            (k, wire::PropertyValue::VarInt(value)) if k == kind => return Some(*value),
            (property::IMMUTABLE_PROPERTIES, wire::PropertyValue::Bytes(bytes)) => {
                let Ok(nested) = wire::decode_properties(bytes, wire::Limits::default()) else {
                    continue;
                };
                for nested_property in nested {
                    if let wire::PropertyValue::VarInt(value) = nested_property.value {
                        if nested_property.kind == kind {
                            return Some(value);
                        }
                    }
                }
            }
            _ => {}
        }
    }
    None
}

pub(super) fn publisher_priority(properties: &[wire::Property]) -> anyhow::Result<u8> {
    match property_value(properties, property::DEFAULT_PUBLISHER_PRIORITY) {
        Some(value) => {
            u8::try_from(value).map_err(|_| anyhow::anyhow!("invalid publisher priority"))
        }
        None => Ok(wire::priority::DEFAULT_PUBLISHER),
    }
}

pub(in crate::moqt) fn validate_properties(properties: &[wire::Property]) -> anyhow::Result<()> {
    validate_property_scope(properties, false, &mut HashSet::new())
}

pub(super) fn validate_object_properties(properties: &[wire::Property]) -> anyhow::Result<()> {
    validate_property_scope(properties, true, &mut HashSet::new())
}

fn validate_property_scope(
    properties: &[wire::Property],
    object: bool,
    seen: &mut HashSet<u64>,
) -> anyhow::Result<()> {
    for property in properties {
        if property::is_mandatory(property.kind) {
            anyhow::bail!(if object {
                "mandatory track property in object"
            } else {
                "mandatory track extension"
            });
        }
        if matches!(
            property.kind,
            property::OBJECT_DELIVERY_TIMEOUT
                | property::MAX_CACHE_DURATION
                | property::SUBGROUP_DELIVERY_TIMEOUT
                | property::IMMUTABLE_PROPERTIES
                | property::DEFAULT_PUBLISHER_PRIORITY
                | property::DEFAULT_PUBLISHER_GROUP_ORDER
                | property::DYNAMIC_GROUPS
        ) && !seen.insert(property.kind)
        {
            anyhow::bail!("duplicate supported property");
        }
        if object
            && matches!(
                property.kind,
                property::DEFAULT_PUBLISHER_PRIORITY
                    | property::DEFAULT_PUBLISHER_GROUP_ORDER
                    | property::DYNAMIC_GROUPS
            )
        {
            anyhow::bail!("track-only property in object");
        }
        if property.kind == property::IMMUTABLE_PROPERTIES {
            let wire::PropertyValue::Bytes(bytes) = &property.value else {
                anyhow::bail!("invalid immutable properties");
            };
            let nested = wire::decode_properties(bytes, wire::Limits::default())?;
            if nested
                .iter()
                .any(|p| p.kind == property::IMMUTABLE_PROPERTIES)
            {
                anyhow::bail!("nested immutable properties");
            }
            validate_property_scope(&nested, object, seen)?;
        }
        if let wire::PropertyValue::VarInt(value) = property.value {
            let valid = match property.kind {
                property::DEFAULT_PUBLISHER_PRIORITY => u8::try_from(value).is_ok(),
                property::DEFAULT_PUBLISHER_GROUP_ORDER => {
                    value == u64::from(group_order::ASCENDING)
                        || value == u64::from(group_order::DESCENDING)
                }
                property::DYNAMIC_GROUPS => value <= 1,
                _ => true,
            };
            anyhow::ensure!(valid, "invalid track property value");
        }
    }
    Ok(())
}

pub(in crate::moqt) fn max_cache_duration(
    stored: &Stored,
    properties: &[wire::Property],
) -> Option<Duration> {
    property_value(&stored.object.properties, property::MAX_CACHE_DURATION)
        .or_else(|| property_value(properties, property::MAX_CACHE_DURATION))
        .map(Duration::from_millis)
}

pub(in crate::moqt) fn expired(stored: &Stored, properties: &[wire::Property]) -> bool {
    max_cache_duration(stored, properties).is_some_and(|ttl| stored.received.elapsed() > ttl)
}
