use anyhow::Result;
use std::{fs, io, path::Path};

const PRIVATE_NAMES: &[&str] = &[".git", ".env", ".aws", ".ssh"];
const MAX_ENTRIES: usize = 32_768;
const MAX_RULES: usize = 512;
const MAX_IGNORE_BYTES: u64 = 64 * 1024;

pub(crate) fn private_rules() -> Vec<String> {
    let mut rules: Vec<String> = PRIVATE_NAMES.iter().map(ToString::to_string).collect();
    rules.extend(
        [
            ".env.*",
            "/.buildpool-state",
            "/.buildpool-out",
            ".buildpool-export-*",
        ]
        .into_iter()
        .map(ToString::to_string),
    );
    rules
}

/// Only stage trees whose filters can also be applied before copying. More
/// expressive Git rules or Dagger globs go through the ordinary Dagger import.
pub(crate) fn rules(source: &Path, excludes: &[String]) -> Result<Option<Vec<String>>> {
    if !source.join(".git").exists()
        && source
            .ancestors()
            .skip(1)
            .any(|ancestor| ancestor.join(".git").exists())
    {
        // Dagger applies ignore files from the repository root to subdirectory
        // submissions. A standalone mirror cannot provide those ancestors.
        return Ok(None);
    }
    let mut rules = private_rules();
    for pattern in excludes {
        let Some(pattern) = simple(pattern) else {
            return Ok(None);
        };
        rules.push(format!("/{pattern}"));
    }

    let mut directories = vec![source.to_path_buf()];
    let mut entries = 0;
    while let Some(directory) = directories.pop() {
        let ignored = directory.join(".gitignore");
        match fs::symlink_metadata(&ignored) {
            Ok(metadata) => {
                if !metadata.is_file() || metadata.len() > MAX_IGNORE_BYTES {
                    return Ok(None);
                }
                let contents = fs::read_to_string(ignored)?;
                let relative = directory.strip_prefix(source)?;
                let Some(relative) = relative.to_str() else {
                    return Ok(None);
                };
                if !relative.is_empty() && simple(relative).is_none_or(|path| path.contains('*')) {
                    return Ok(None);
                }
                for line in contents.lines() {
                    if line.is_empty() || line.starts_with('#') {
                        continue;
                    }
                    let directory_only = line.ends_with('/');
                    let anchored = line.starts_with('/');
                    let line = line.strip_prefix('/').unwrap_or(line);
                    let line = line.strip_suffix('/').unwrap_or(line);
                    let Some(pattern) = simple(line) else {
                        return Ok(None);
                    };
                    let tail = if directory_only { "/" } else { "" };
                    let rule = match (relative.is_empty(), anchored || pattern.contains('/')) {
                        (true, true) => format!("/{pattern}{tail}"),
                        (true, false) => format!("{pattern}{tail}"),
                        (false, true) => format!("/{relative}/{pattern}{tail}"),
                        (false, false) => {
                            // macOS openrsync requires a separate match for
                            // files immediately beneath this directory.
                            rules.push(format!("/{relative}/{pattern}{tail}"));
                            format!("/{relative}/**/{pattern}{tail}")
                        }
                    };
                    rules.push(rule);
                    if rules.len() > MAX_RULES {
                        return Ok(None);
                    }
                }
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }

        for entry in fs::read_dir(directory)? {
            entries += 1;
            if entries > MAX_ENTRIES {
                return Ok(None);
            }
            let entry = entry?;
            let kind = entry.file_type()?;
            if kind.is_dir() && !PRIVATE_NAMES.iter().any(|name| entry.file_name() == *name) {
                directories.push(entry.path());
            }
            if !kind.is_file() && !kind.is_dir() && !kind.is_symlink() {
                return Ok(None);
            }
        }
    }
    Ok(Some(rules))
}

fn simple(pattern: &str) -> Option<&str> {
    (!pattern.contains("**")
        && pattern.split('/').all(|component| {
            !matches!(component, "" | "." | "..")
                && component
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || b"-_.*".contains(&byte))
        }))
    .then_some(pattern)
}
