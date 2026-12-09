use crate::{
    CoCo, CoCoError,
    db::Database,
    model::{CoCoClass, CoCoRule},
};
use serde_json::Value;
use std::{
    borrow::Cow,
    collections::HashSet,
    fs,
    path::{Path, PathBuf},
};
use tracing::{debug, trace};

/// Declarative bundle of classes, objects, and rules to seed into a [`CoCo`]
/// instance if not already present.
#[derive(Clone, Debug, Default)]
pub struct Seed {
    pub classes: Vec<CoCoClass>,
    pub objects: Vec<Value>,
    pub rules: Vec<CoCoRule>,
}

/// Summary of entities created or skipped during [`CoCo::seed`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SeedReport {
    pub classes_created: usize,
    pub classes_skipped: usize,
    pub objects_created: usize,
    pub objects_skipped: usize,
    pub rules_created: usize,
    pub rules_skipped: usize,
}

impl Seed {
    pub fn new() -> Self {
        Self::default()
    }

    /// Merges another [`Seed`] into this one.
    pub fn merge(&mut self, other: Seed) {
        self.classes.extend(other.classes);
        self.objects.extend(other.objects);
        self.rules.extend(other.rules);
    }

    /// Loads a [`Seed`] from a directory with optional `classes/` (`.json`),
    /// `objects/` (`.json`), and `rules/` (`.clp`) subdirectories.
    pub fn from_dir(root: impl AsRef<Path>) -> Result<Self, CoCoError> {
        let root = root.as_ref();
        if !root.is_dir() {
            return Err(CoCoError::InvalidValue(format!("Seed directory '{}' does not exist or is not a directory", root.display())));
        }

        let mut seed = Self::new();

        for path in collect_files(&root.join("classes"), "json")? {
            let bytes = fs::read(&path)?;
            seed.add_classes_json(&path.display().to_string(), &bytes)?;
        }

        for path in collect_files(&root.join("objects"), "json")? {
            let bytes = fs::read(&path)?;
            seed.add_objects_json(&path.display().to_string(), &bytes)?;
        }

        for path in collect_files(&root.join("rules"), "clp")? {
            let bytes = fs::read(&path)?;
            let rule_name = file_stem_str(&path)?;
            seed.add_rule_clp(rule_name, &bytes)?;
        }

        Ok(seed)
    }

    /// Loads a [`Seed`] from an iterator of `(relative_path, bytes)` pairs
    /// following the `classes/*.json`, `objects/*.json`, `rules/*.clp` layout.
    ///
    /// Designed to interoperate directly with `rust-embed` or in-memory fixtures.
    pub fn from_files<'a, I, P>(files: I) -> Result<Self, CoCoError>
    where
        I: IntoIterator<Item = (P, Cow<'a, [u8]>)>,
        P: AsRef<str>,
    {
        let mut entries: Vec<(String, Cow<'a, [u8]>)> = files.into_iter().map(|(p, data)| (p.as_ref().replace('\\', "/"), data)).collect();
        entries.sort_by(|a, b| a.0.cmp(&b.0));

        let mut seed = Self::new();
        for (raw_path, data) in entries {
            let trimmed = raw_path.trim_start_matches("./").trim_start_matches('/');
            let Some((section, _rest)) = trimmed.split_once('/') else {
                continue;
            };

            match section {
                "classes" if trimmed.ends_with(".json") => {
                    seed.add_classes_json(trimmed, data.as_ref())?;
                }
                "objects" if trimmed.ends_with(".json") => {
                    seed.add_objects_json(trimmed, data.as_ref())?;
                }
                "rules" if trimmed.ends_with(".clp") => {
                    let rule_name = file_stem_str(Path::new(trimmed))?;
                    seed.add_rule_clp(rule_name, data.as_ref())?;
                }
                _ => {}
            }
        }

        Ok(seed)
    }

    /// Parses one class object or a JSON array of classes from UTF-8 JSON bytes.
    pub fn add_classes_json(&mut self, source: &str, bytes: &[u8]) -> Result<(), CoCoError> {
        let value: Value = serde_json::from_slice(bytes).map_err(|e| CoCoError::JsonParse(format!("Failed to parse class '{source}': {e}")))?;

        match value {
            Value::Array(_) => {
                let parsed: Vec<CoCoClass> = serde_json::from_value(value).map_err(|e| CoCoError::JsonParse(format!("Failed to deserialize classes '{source}': {e}")))?;
                self.classes.extend(parsed);
            }
            _ => {
                let parsed: CoCoClass = serde_json::from_value(value).map_err(|e| CoCoError::JsonParse(format!("Failed to deserialize class '{source}': {e}")))?;
                self.classes.push(parsed);
            }
        }
        Ok(())
    }

    /// Parses one object or a JSON array of objects from UTF-8 JSON bytes.
    ///
    /// Every seeded object must specify a non-empty string `"id"` so seeding
    /// remains idempotent across restarts.
    pub fn add_objects_json(&mut self, source: &str, bytes: &[u8]) -> Result<(), CoCoError> {
        let value: Value = serde_json::from_slice(bytes).map_err(|e| CoCoError::JsonParse(format!("Failed to parse object '{source}': {e}")))?;

        let items = match value {
            Value::Array(arr) => arr,
            other => vec![other],
        };

        for item in items {
            let id = item.get("id").and_then(Value::as_str).map(str::trim);
            if id.is_none_or(str::is_empty) {
                return Err(CoCoError::InvalidValue(format!("Seed object in '{source}' must contain a non-empty string 'id' field")));
            }
            self.objects.push(item);
        }
        Ok(())
    }

    /// Adds a CLIPS rule from UTF-8 `.clp` bytes.
    pub fn add_rule_clp(&mut self, name: impl Into<String>, bytes: &[u8]) -> Result<(), CoCoError> {
        let name = name.into();
        let content = std::str::from_utf8(bytes).map_err(|e| CoCoError::InvalidValue(format!("Rule '{name}' is not valid UTF-8: {e}")))?.to_owned();
        self.rules.push(CoCoRule { name, content });
        Ok(())
    }
}

impl<D: Database> CoCo<D> {
    /// Idempotently seeds missing classes, objects, and rules into this instance.
    ///
    /// Classes are created in topological inheritance order; existing classes,
    /// objects (matched by `"id"`), and rules (matched by `name`) are skipped.
    pub async fn seed(&self, seed: Seed) -> Result<SeedReport, CoCoError> {
        let mut report = SeedReport::default();

        // 1. Classes (topological order over `parents`)
        let mut existing_classes: HashSet<String> = self.get_classes().await?.into_iter().map(|c| c.name).collect();

        let mut seen_pending = HashSet::new();
        let mut pending_classes = Vec::new();
        for class in seed.classes {
            if existing_classes.contains(&class.name) || !seen_pending.insert(class.name.clone()) {
                trace!("Class '{}' already exists, skipping", class.name);
                report.classes_skipped += 1;
            } else {
                pending_classes.push(class);
            }
        }
        pending_classes.sort_by(|a, b| a.name.cmp(&b.name));

        while !pending_classes.is_empty() {
            let mut next_pending = Vec::new();
            let mut progressed = false;

            for class in pending_classes {
                let parents_ready = class.parents.as_ref().is_none_or(|parents| parents.is_subset(&existing_classes));

                if parents_ready {
                    let name = class.name.clone();
                    debug!("Seeding class '{name}'");
                    self.create_class(class).await?;
                    existing_classes.insert(name);
                    report.classes_created += 1;
                    progressed = true;
                } else {
                    next_pending.push(class);
                }
            }

            if !progressed {
                let unresolved: Vec<&str> = next_pending.iter().map(|c| c.name.as_str()).collect();
                return Err(CoCoError::InvalidValue(format!("Cannot resolve class hierarchy (missing parent or cycle) for: {}", unresolved.join(", "))));
            }
            pending_classes = next_pending;
        }

        // 2. Objects (idempotent by explicit `id`)
        let mut existing_objects: HashSet<String> = self.get_objects().await?.into_iter().filter_map(|o| o.id).collect();

        for raw in seed.objects {
            let id = raw.get("id").and_then(Value::as_str).ok_or_else(|| CoCoError::InvalidValue("Seed object must contain a string 'id' field".to_owned()))?.to_owned();

            if existing_objects.contains(&id) {
                trace!("Object '{id}' already exists, skipping");
                report.objects_skipped += 1;
            } else {
                debug!("Seeding object '{id}'");
                let created_id = self.create_object_from_json(raw).await?;
                existing_objects.insert(created_id);
                report.objects_created += 1;
            }
        }

        // 3. Rules (idempotent by `name`)
        let mut existing_rules: HashSet<String> = self.get_rules().await?.into_iter().map(|r| r.name).collect();

        for rule in seed.rules {
            if existing_rules.contains(&rule.name) {
                trace!("Rule '{}' already exists, skipping", rule.name);
                report.rules_skipped += 1;
            } else {
                let name = rule.name.clone();
                debug!("Seeding rule '{name}'");
                self.create_rule(rule).await?;
                existing_rules.insert(name);
                report.rules_created += 1;
            }
        }

        Ok(report)
    }

    /// Builder-style variant of [`CoCo::seed`] for chaining during startup.
    pub async fn with_seed(self, seed: Seed) -> Result<Self, CoCoError> {
        let report = self.seed(seed).await?;
        tracing::info!(?report, "Knowledge base seed applied");
        Ok(self)
    }
}

fn collect_files(dir: &Path, ext: &str) -> Result<Vec<PathBuf>, CoCoError> {
    if !dir.exists() {
        return Ok(Vec::new());
    }

    let mut out = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(current) = stack.pop() {
        for entry in fs::read_dir(&current)? {
            let path = entry?.path();
            if path.is_dir() {
                stack.push(path);
            } else if path.extension().and_then(|e| e.to_str()) == Some(ext) {
                out.push(path);
            }
        }
    }
    out.sort();
    Ok(out)
}

fn file_stem_str(path: &Path) -> Result<String, CoCoError> {
    path.file_stem().and_then(|s| s.to_str()).map(str::to_owned).ok_or_else(|| CoCoError::InvalidValue(format!("Invalid file name: '{}'", path.display())))
}
