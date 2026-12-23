//! Declarative, idempotent seeding of classes, objects, and CLIPS rules for
//! [`CoCo`].
//!
//! A [`Seed`] collects schema definitions, initial object instances, and
//! `.clp` rules from disk ([`Seed::from_dir`]), embedded/in-memory files
//! ([`Seed::from_files`]), or programmatic calls, and applies them to a running
//! [`CoCo`] instance via [`CoCo::seed`] or [`CoCo::with_seed`].
//!
//! # Directory Layout
//!
//! Both [`Seed::from_dir`] and [`Seed::from_files`] expect an optional
//! three-folder structure (subdirectories are scanned recursively in sorted
//! path order):
//!
//! ```text
//! seed/
//! ├── classes/
//! │   └── *.json   # Single CoCoClass object or JSON array of CoCoClass objects
//! ├── objects/
//! │   └── *.json   # Single object or JSON array of objects (each with an explicit "id")
//! └── rules/
//!     └── *.clp    # One CLIPS rule per file (rule name derived from file stem)
//! ```
//!
//! # Idempotency & Ordering
//!
//! Entities are applied in dependency order — **classes**, then **objects**,
//! then **rules** — skipping anything that is already present:
//!
//! - **Classes** are sorted topologically over `parents` before creation and
//!   matched by [`CoCoClass::name`].
//! - **Objects** require an explicit non-empty `"id"` without whitespace and
//!   are matched by ID.
//! - **Rules** are matched by [`CoCoRule::name`].
//!
//! # Examples
//!
//! Loading a seed directory at startup:
//!
//! ```no_run
//! use coco::{CoCo, CoCoError, db::Database, seed::Seed};
//!
//! async fn start<D: Database>(db: D) -> Result<CoCo<D>, CoCoError> {
//!     let seed = Seed::from_dir("./seed")?;
//!     CoCo::new(db).await?.with_seed(seed).await
//! }
//! ```
//!
//! Building a seed from embedded or in-memory files (e.g., via `rust-embed`):
//!
//! ```ignore
//! use coco::seed::Seed;
//! use rust_embed::Embed;
//!
//! #[derive(Embed)]
//! #[folder = "seed/"]
//! struct SeedAssets;
//!
//! let files = SeedAssets::iter()
//!     .filter_map(|path| SeedAssets::get(&path).map(|f| (path, f.data)));
//! let seed = Seed::from_files(files)?;
//! ```

use crate::{
    CoCo, CoCoError,
    db::Database,
    model::{CoCoClass, CoCoRule, sort_classes_topologically},
};
use serde_json::Value;
use std::{
    borrow::Cow,
    collections::HashSet,
    fs,
    path::{Path, PathBuf},
};
use tracing::{debug, info, trace};

/// Declarative bundle of classes, objects, and rules to seed into a [`CoCo`]
/// instance if not already present.
///
/// Construct a `Seed` from disk with [`Seed::from_dir`], from an iterator of
/// in-memory files with [`Seed::from_files`], or incrementally via
/// [`Seed::new`], [`Seed::add_classes_json`], [`Seed::add_objects_json`],
/// [`Seed::add_rule_clp`], and [`Seed::merge`].
#[derive(Clone, Debug, Default)]
pub struct Seed {
    /// Class definitions to register (created in topological inheritance order).
    pub classes: Vec<CoCoClass>,
    /// Raw JSON object payloads to create (each must include a non-empty `"id"` without whitespace).
    pub objects: Vec<Value>,
    /// CLIPS rules to compile and persist.
    pub rules: Vec<CoCoRule>,
}

/// Summary of entities created or skipped during [`CoCo::seed`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SeedReport {
    /// Number of new classes created.
    pub classes_created: usize,
    /// Number of classes skipped because they already existed (or were duplicated in the seed).
    pub classes_skipped: usize,
    /// Number of new objects created.
    pub objects_created: usize,
    /// Number of objects skipped because an object with the same ID already existed.
    pub objects_skipped: usize,
    /// Number of new rules created.
    pub rules_created: usize,
    /// Number of rules skipped because a rule with the same name already existed.
    pub rules_skipped: usize,
}

impl Seed {
    /// Creates an empty [`Seed`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Appends all classes, objects, and rules from `other` into `self`.
    pub fn merge(&mut self, other: Seed) {
        self.classes.extend(other.classes);
        self.objects.extend(other.objects);
        self.rules.extend(other.rules);
    }

    /// Loads a [`Seed`] from a directory with optional `classes/` (`.json`),
    /// `objects/` (`.json`), and `rules/` (`.clp`) subdirectories.
    ///
    /// Subdirectories are traversed recursively and files are processed in
    /// sorted path order. Missing subdirectories are treated as empty.
    ///
    /// # Errors
    ///
    /// Returns [`CoCoError::InvalidValue`] if `root` does not exist or is not
    /// a directory (or if a seeded object/rule fails validation),
    /// [`CoCoError::Io`] if reading the filesystem fails, or
    /// [`CoCoError::JsonParse`] if any JSON file is malformed.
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
    /// Designed to interoperate directly with `rust-embed` or in-memory
    /// fixtures. Paths are normalized (`\` to `/`), sorted lexicographically,
    /// and unrelated files are ignored.
    ///
    /// # Errors
    ///
    /// Returns [`CoCoError::JsonParse`] if a class or object file contains
    /// invalid JSON, or [`CoCoError::InvalidValue`] if an object lacks a valid
    /// `"id"` or a rule file is not valid UTF-8.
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

    /// Parses a single [`CoCoClass`] or a JSON array of classes from UTF-8 JSON
    /// bytes and appends them to [`Seed::classes`].
    ///
    /// `source` is used only to contextualize error messages (e.g., a file path).
    ///
    /// # Errors
    ///
    /// Returns [`CoCoError::JsonParse`] if `bytes` cannot be parsed or
    /// deserialized into [`CoCoClass`] definition(s).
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

    /// Parses a single object or a JSON array of objects from UTF-8 JSON bytes
    /// and appends them to [`Seed::objects`].
    ///
    /// Every seeded object must specify a non-empty string `"id"` without
    /// whitespace so seeding remains idempotent across restarts. `source` is
    /// used only to contextualize error messages.
    ///
    /// # Errors
    ///
    /// Returns [`CoCoError::JsonParse`] if `bytes` is not valid JSON, or
    /// [`CoCoError::InvalidValue`] if any object is missing a valid `"id"`.
    pub fn add_objects_json(&mut self, source: &str, bytes: &[u8]) -> Result<(), CoCoError> {
        let value: Value = serde_json::from_slice(bytes).map_err(|e| CoCoError::JsonParse(format!("Failed to parse object '{source}': {e}")))?;

        let items = match value {
            Value::Array(arr) => arr,
            other => vec![other],
        };

        for item in items {
            let id = item.get("id").and_then(Value::as_str);
            if id.is_none_or(|s| s.is_empty() || s.chars().any(char::is_whitespace)) {
                return Err(CoCoError::InvalidValue(format!("Seed object in '{source}' must contain a non-empty 'id' without whitespace")));
            }
            self.objects.push(item);
        }
        Ok(())
    }

    /// Decodes UTF-8 `.clp` bytes into a [`CoCoRule`] named `name` and appends
    /// it to [`Seed::rules`].
    ///
    /// # Errors
    ///
    /// Returns [`CoCoError::InvalidValue`] if `bytes` is not valid UTF-8.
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
    /// Missing classes are validated and sorted topologically via
    /// [`sort_classes_topologically`] before any mutation occurs, then objects
    /// (matched by `"id"`) and rules (matched by `name`) are created in turn.
    /// Existing entities are left untouched and counted in the returned
    /// [`SeedReport`].
    ///
    /// # Errors
    ///
    /// Returns [`CoCoError::InvalidValue`] if the class hierarchy contains an
    /// unknown parent or cycle, or if an object payload fails validation;
    /// [`CoCoError::JsonParse`] if an object payload cannot be decoded against
    /// its class schema; [`CoCoError::KnowledgeBase`] if CLIPS rejects a class,
    /// object, or rule; or [`CoCoError::Database`] if persistence fails.
    pub async fn seed(&self, seed: Seed) -> Result<SeedReport, CoCoError> {
        let mut report = SeedReport::default();

        // 1. Classes (topological order over `parents`)
        let existing_classes: HashSet<String> = self.get_classes().await?.into_iter().map(|c| c.name).collect();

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

        for class in sort_classes_topologically(pending_classes, &existing_classes)? {
            debug!("Seeding class '{}'", class.name);
            self.create_class(class).await?;
            report.classes_created += 1;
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

    /// Consuming, builder-style wrapper around [`CoCo::seed`] for chaining
    /// during startup.
    ///
    /// Logs the resulting [`SeedReport`] at `info` level before returning
    /// `self`.
    ///
    /// # Errors
    ///
    /// Propagates any [`CoCoError`] returned by [`CoCo::seed`].
    pub async fn with_seed(self, seed: Seed) -> Result<Self, CoCoError> {
        let report = self.seed(seed).await?;
        info!(?report, "Knowledge base seed applied");
        Ok(self)
    }
}

/// Recursively collects files with extension `ext` under `dir`, returning them
/// in sorted path order (or an empty `Vec` if `dir` does not exist).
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

/// Extracts the UTF-8 file stem of `path` to use as a CLIPS rule name.
fn file_stem_str(path: &Path) -> Result<String, CoCoError> {
    path.file_stem().and_then(|s| s.to_str()).map(str::to_owned).ok_or_else(|| CoCoError::InvalidValue(format!("Invalid file name: '{}'", path.display())))
}
