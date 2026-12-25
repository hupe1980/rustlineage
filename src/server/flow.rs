//! What one event says flows where: event-level datasets and the lineage facets, as one.

use super::index::{ColumnKey, Key};
use crate::facets::{ColumnLineage, DatasetLineage, JobLineage, LineageEntry, LineageInput};
use crate::{Dataset, Event, Job};
use std::collections::{BTreeMap, BTreeSet};

/// Output field → the input fields it is computed from.
pub(crate) type Columns = BTreeMap<String, BTreeSet<ColumnKey>>;

/// The datasets an event's job reads and writes, and the column lineage of any dataset it
/// describes. Entries about other jobs are left out: an event speaks for its own.
#[derive(Debug, Default)]
pub(crate) struct Flow {
    pub inputs: BTreeSet<Key>,
    pub outputs: BTreeSet<Key>,
    pub columns: BTreeMap<Key, Columns>,
    /// Sources named by lineage facets, repeated ones included: the work this event asks for.
    pub sources: usize,
}

impl Flow {
    pub fn of(event: &Event) -> Self {
        let mut flow = Self::default();
        match event {
            Event::Run(e) => flow.job(&e.job, &e.inputs, &e.outputs),
            Event::Job(e) => flow.job(&e.job, &e.inputs, &e.outputs),
            Event::Dataset(e) => {
                flow.dataset(&e.dataset);
            }
        }
        flow
    }

    pub fn is_empty(&self) -> bool {
        self.inputs.is_empty() && self.outputs.is_empty()
    }

    fn job(&mut self, job: &Job, inputs: &[Dataset], outputs: &[Dataset]) {
        for input in inputs {
            self.dataset(input);
            self.inputs.insert(key(input));
        }
        for output in outputs {
            let sources = self.dataset(output);
            self.inputs.extend(sources);
            self.outputs.insert(key(output));
        }
        let Ok(Some(lineage)) = job.facet::<JobLineage>() else {
            return;
        };
        for entry in lineage.entries {
            match entry {
                LineageEntry::Dataset {
                    namespace,
                    name,
                    inputs,
                    fields,
                } => {
                    let target = (namespace, name);
                    let facet = DatasetLineage { inputs, fields };
                    let sources = self.explicit(&target, facet);
                    self.inputs.extend(sources);
                    self.outputs.insert(target);
                }
                LineageEntry::Job {
                    namespace,
                    name,
                    inputs,
                    ..
                } => {
                    self.sources += 1 + inputs.len();
                    let own = namespace.is_none_or(|ns| ns == job.namespace)
                        && name.is_none_or(|name| name == job.name);
                    if own {
                        self.inputs
                            .extend(inputs.into_iter().filter_map(|i| source(i).map(|s| s.0)));
                    }
                }
            }
        }
    }

    /// Read a dataset's lineage facets; the datasets they name as its sources.
    fn dataset(&mut self, dataset: &Dataset) -> BTreeSet<Key> {
        if dataset.facets.contains_key("columnLineage") {
            // Reported, if only as deleted: it replaces what was known.
            self.columns.entry(key(dataset)).or_default();
        }
        if let Ok(Some(facet)) = dataset.facet::<ColumnLineage>() {
            self.sources += facet.dataset.len();
            let columns = self.columns.entry(key(dataset)).or_default();
            for (field, from) in facet.fields {
                self.sources += 1 + from.input_fields.len();
                let from = from.input_fields.into_iter();
                columns
                    .entry(field)
                    .or_default()
                    .extend(from.map(|i| (i.namespace, i.name, i.field)));
            }
        }
        match dataset.facet::<DatasetLineage>() {
            Ok(Some(facet)) => self.explicit(&key(dataset), facet),
            _ => BTreeSet::new(),
        }
    }

    /// Read explicit lineage of `target`; the datasets named as its sources.
    fn explicit(&mut self, target: &Key, lineage: DatasetLineage) -> BTreeSet<Key> {
        self.sources += 1 + lineage.inputs.len();
        let mut from: BTreeSet<Key> = lineage
            .inputs
            .into_iter()
            .filter_map(|input| source(input).map(|(dataset, _)| dataset))
            .collect();
        for (field, entry) in lineage.fields {
            self.sources += 1 + entry.inputs.len();
            for (dataset, input_field) in entry.inputs.into_iter().filter_map(source) {
                if let Some(input_field) = input_field {
                    let columns = self.columns.entry(target.clone()).or_default();
                    columns.entry(field.clone()).or_default().insert((
                        dataset.0.clone(),
                        dataset.1.clone(),
                        input_field,
                    ));
                }
                from.insert(dataset);
            }
        }
        from
    }
}

fn key(dataset: &Dataset) -> Key {
    (dataset.namespace.clone(), dataset.name.clone())
}

fn source(input: LineageInput) -> Option<(Key, Option<String>)> {
    match input {
        LineageInput::Dataset {
            namespace,
            name,
            field,
            ..
        } => Some(((namespace, name), field)),
        LineageInput::Job { .. } => None,
    }
}
