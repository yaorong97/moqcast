//! Cache snapshots for FETCH and the records needed to describe a requested range.
use super::{Key, Registry, Stored, TrackMetadata};
use moqcast_transport::moqt::{self as wire, request_error};
use std::{collections::BTreeMap, sync::Arc};

impl Registry {
    pub(in crate::moqt) fn fetch_snapshot(
        &self,
        key: &Key,
        start: wire::Location,
        end: wire::Location,
    ) -> Result<FetchSnapshot, u64> {
        let t = self.tracks.get(key).ok_or(request_error::DOES_NOT_EXIST)?;
        let largest = t.largest.ok_or(request_error::INVALID_RANGE)?;
        if start > largest
            || end.group_id < start.group_id
            || end.group_id == start.group_id && end.object_id < start.object_id
        {
            return Err(request_error::INVALID_RANGE);
        }
        let actual = end.min(largest);
        let objects = t.cache.snapshot_range(start, actual);
        Ok(FetchSnapshot {
            track: t.metadata(),
            end: actual,
            objects,
            start,
        })
    }
}

pub(in crate::moqt) struct FetchSnapshot {
    pub track: TrackMetadata,
    pub end: wire::Location,
    pub objects: Vec<Arc<Stored>>,
    start: wire::Location,
}
pub(in crate::moqt) enum PlannedRecord {
    Object(usize),
    End(wire::FetchRecord),
    Range {
        kind: wire::RangeKind,
        location: wire::Location,
    },
}
impl FetchSnapshot {
    /// Every hole in a relay cache has unknown status, never asserted nonexistent.
    /// This remains correct after eviction or loss of the original publisher.
    #[cfg(test)]
    pub(in crate::moqt) fn records(&self, descending: bool) -> Vec<wire::FetchRecord> {
        self.plan(descending)
            .into_iter()
            .map(|p| match p {
                PlannedRecord::Object(i) => wire::FetchRecord::Object(
                    self.objects[i].object.clone().map_payload(|p| p.to_bytes()),
                ),
                PlannedRecord::End(record) => record,
                PlannedRecord::Range { kind, location } => {
                    wire::FetchRecord::EndOfRange { kind, location }
                }
            })
            .collect()
    }

    pub(in crate::moqt) fn plan(&self, descending: bool) -> Vec<PlannedRecord> {
        let mut groups: BTreeMap<u64, Vec<usize>> = BTreeMap::new();
        for (index, object) in self.objects.iter().enumerate() {
            groups
                .entry(object.object.group_id)
                .or_default()
                .push(index);
        }
        groups.entry(self.start.group_id).or_default();
        groups.entry(self.end.group_id).or_default();
        let mut groups = groups.into_iter().collect::<Vec<_>>();
        if descending {
            groups.reverse()
        }
        let mut records = Vec::new();
        let mut previous_group: Option<u64> = None;
        for (group, objects) in groups {
            if let Some(previous) = previous_group {
                if !descending && group > previous.saturating_add(1) {
                    records.push(PlannedRecord::Range {
                        kind: wire::RangeKind::Unknown,
                        location: wire::Location {
                            group_id: group - 1,
                            object_id: u64::MAX,
                        },
                    })
                }
                if descending && previous > group.saturating_add(1) {
                    records.push(PlannedRecord::Range {
                        kind: wire::RangeKind::Unknown,
                        location: wire::Location {
                            group_id: group + 1,
                            object_id: u64::MAX,
                        },
                    })
                }
            }
            let mut terminal = false;
            let mut next = if group == self.start.group_id {
                self.start.object_id
            } else {
                0
            };
            let end = if group == self.end.group_id {
                self.end.object_id
            } else {
                u64::MAX
            };
            for index in objects {
                let stored = &self.objects[index];
                let location = stored.object.location();
                if location.object_id > next {
                    records.push(PlannedRecord::Range {
                        kind: wire::RangeKind::Unknown,
                        location: wire::Location {
                            group_id: group,
                            object_id: location.object_id - 1,
                        },
                    })
                }
                if stored.object.status == wire::ObjectStatus::Normal {
                    records.push(PlannedRecord::Object(index));
                    next = location.object_id.saturating_add(1);
                } else {
                    let follows_object = matches!(records.last(), Some(PlannedRecord::Object(i))
                        if self.objects[*i].object.group_id == group && self.objects[*i].object.object_id.checked_add(1) == Some(location.object_id));
                    if follows_object {
                        records.push(PlannedRecord::End(
                            if stored.object.status == wire::ObjectStatus::EndOfTrack {
                                wire::FetchRecord::EndOfTrack
                            } else {
                                wire::FetchRecord::EndOfGroup
                            },
                        ));
                    } else {
                        records.push(PlannedRecord::Range {
                            kind: wire::RangeKind::NonExistent,
                            location: wire::Location {
                                group_id: group,
                                object_id: end,
                            },
                        });
                    }
                    next = end.saturating_add(1);
                    terminal = true;
                    break;
                }
            }
            if !terminal && next <= end {
                records.push(PlannedRecord::Range {
                    kind: wire::RangeKind::Unknown,
                    location: wire::Location {
                        group_id: group,
                        object_id: end,
                    },
                })
            }
            previous_group = Some(group);
        }
        records
    }
}

#[cfg(test)]
mod tests {
    use super::super::test_registry;
    use crate::moqt::tests::support::{object, stored};
    use moqcast_transport::moqt::{self as wire, Location, ObjectStatus};
    use std::sync::Arc;

    #[test]
    fn fetch_end_is_inclusive_including_object_zero() {
        let (mut registry, owner, key) = test_registry();
        for id in 0..4 {
            registry.ingest(&key, owner, stored(8, id)).unwrap();
        }
        registry.ingest(&key, owner, stored(9, 0)).unwrap();
        let snapshot = registry
            .fetch_snapshot(
                &key,
                Location {
                    group_id: 8,
                    object_id: 1,
                },
                Location {
                    group_id: 8,
                    object_id: 3,
                },
            )
            .unwrap();
        assert_eq!(
            snapshot
                .objects
                .iter()
                .map(|o| o.object.object_id)
                .collect::<Vec<_>>(),
            vec![1, 2, 3]
        );
        let snapshot = registry
            .fetch_snapshot(
                &key,
                Location {
                    group_id: 8,
                    object_id: 0,
                },
                Location {
                    group_id: 8,
                    object_id: 0,
                },
            )
            .unwrap();
        assert_eq!(snapshot.objects.len(), 1);
    }

    #[test]
    fn sparse_cache_never_asserts_holes_do_not_exist() {
        let (mut registry, owner, key) = test_registry();
        registry.ingest(&key, owner, stored(8, 2)).unwrap();
        let snapshot = registry
            .fetch_snapshot(
                &key,
                Location {
                    group_id: 8,
                    object_id: 0,
                },
                Location {
                    group_id: 8,
                    object_id: u64::MAX,
                },
            )
            .unwrap();
        let records = snapshot.records(false);
        assert!(matches!(
            records[0],
            wire::FetchRecord::EndOfRange {
                kind: wire::RangeKind::Unknown,
                location: Location {
                    group_id: 8,
                    object_id: 1
                }
            }
        ));
        assert!(
            matches!(&records[1], wire::FetchRecord::Object(o) if o.payload == object(8, 2).payload)
        );
    }

    #[test]
    fn ascending_and_descending_fetch_keep_properties_and_subgroups() {
        let (mut registry, owner, key) = test_registry();
        for (group, id) in [(2, 0), (2, 2), (4, 0)] {
            registry.ingest(&key, owner, stored(group, id)).unwrap();
        }
        let snapshot = registry
            .fetch_snapshot(
                &key,
                Location {
                    group_id: 2,
                    object_id: 0,
                },
                Location {
                    group_id: 4,
                    object_id: 0,
                },
            )
            .unwrap();
        for descending in [false, true] {
            let order = if descending {
                wire::GroupOrder::Descending
            } else {
                wire::GroupOrder::Ascending
            };
            let mut writer = wire::FetchWriter::new(0, order, wire::Limits::default());
            let mut bytes = writer.header_bytes().to_vec();
            for record in snapshot.records(descending) {
                writer.write_record(&record, &mut bytes).unwrap();
            }
            let mut reader = wire::FetchReader::new(order, wire::Limits::default());
            let records = reader.push(&bytes).unwrap();
            reader.finish().unwrap();
            let objects = records
                .into_iter()
                .filter_map(|r| {
                    if let wire::FetchRecord::Object(o) = r {
                        Some(o)
                    } else {
                        None
                    }
                })
                .collect::<Vec<_>>();
            let expected = if descending {
                vec![object(4, 0), object(2, 0), object(2, 2)]
            } else {
                vec![object(2, 0), object(2, 2), object(4, 0)]
            };
            assert_eq!(objects, expected);
        }
    }

    #[test]
    fn fetch_terminal_status_becomes_end_indicator_not_empty_payload() {
        let (mut registry, owner, key) = test_registry();
        registry.ingest(&key, owner, stored(8, 0)).unwrap();
        let mut terminal = (*stored(8, 1)).clone();
        terminal.object.status = ObjectStatus::EndOfGroup;
        terminal.object.payload.clear();
        terminal.object.properties.clear();
        registry.ingest(&key, owner, Arc::new(terminal)).unwrap();
        let snapshot = registry
            .fetch_snapshot(
                &key,
                Location {
                    group_id: 8,
                    object_id: 0,
                },
                Location {
                    group_id: 8,
                    object_id: u64::MAX,
                },
            )
            .unwrap();
        let records = snapshot.records(false);
        assert!(matches!(records[0], wire::FetchRecord::Object(_)));
        assert!(matches!(records[1], wire::FetchRecord::EndOfGroup));
    }
}
