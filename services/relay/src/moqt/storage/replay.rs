//! Cache snapshots for FETCH and the records needed to describe a requested range.
use super::{Key, Registry, Stored, TrackMetadata};
use moqcast_transport::moqt::{self as wire, request_error};
use std::{collections::BTreeMap, sync::Arc, time::Instant};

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
        let requested_end = end;
        let actual = requested_end.min(largest);
        let now = Instant::now();
        let objects = t
            .objects
            .range(start..=actual)
            .filter(|(_, object)| object.expires_at.is_none_or(|deadline| deadline >= now))
            .map(|(_, object)| object.clone())
            .collect();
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
