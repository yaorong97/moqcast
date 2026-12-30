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

pub(in crate::moqt) fn validate_track_properties(
    properties: &[wire::Property],
) -> anyhow::Result<()> {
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

pub(super) fn max_cache_duration(properties: &[wire::Property]) -> Option<Duration> {
    property_value(properties, property::MAX_CACHE_DURATION).map(Duration::from_millis)
}

#[cfg(test)]
mod tests {
    use super::super::test_registry;
    use super::{property_value, validate_track_properties};
    use crate::moqt::tests::support::stored;
    use moqcast_transport::moqt::{self as wire, property, Property, PropertyValue};
    use std::sync::Arc;

    #[test]
    fn inherited_priority_inside_immutable_properties_and_invalid_values() {
        let nested = wire::encode_properties(&[Property {
            kind: property::DEFAULT_PUBLISHER_PRIORITY,
            value: PropertyValue::VarInt(17),
        }])
        .unwrap();
        let properties = vec![Property {
            kind: property::IMMUTABLE_PROPERTIES,
            value: PropertyValue::Bytes(nested),
        }];
        validate_track_properties(&properties).unwrap();
        assert_eq!(
            property_value(&properties, property::DEFAULT_PUBLISHER_PRIORITY),
            Some(17)
        );
        assert!(validate_track_properties(&[Property {
            kind: property::DEFAULT_PUBLISHER_PRIORITY,
            value: PropertyValue::VarInt(256)
        }])
        .is_err());
    }

    #[test]
    fn draft23_property_scope_duplicates_and_grease() {
        let property = Property {
            kind: property::DEFAULT_PUBLISHER_PRIORITY,
            value: PropertyValue::VarInt(60),
        };
        assert!(validate_track_properties(&[property.clone(), property.clone()]).is_err());
        let (mut registry, owner, key) = test_registry();
        let mut invalid = (*stored(4, 0)).clone();
        invalid.object.properties = vec![property];
        assert!(registry.ingest(&key, owner, Arc::new(invalid)).is_err());
        let grease = (0x4000..=0x7fff).find(|v| (*v - 0x9d) % 0x7f == 0).unwrap();
        let unknown = Property {
            kind: grease,
            value: if grease % 2 == 0 {
                PropertyValue::VarInt(0)
            } else {
                PropertyValue::Bytes(vec![])
            },
        };
        assert!(validate_track_properties(&[unknown.clone(), unknown]).is_ok());
    }
}
