use std::collections::HashSet;
use std::path::PathBuf;
use std::time::Duration;
use tokio::process::Command;
use tokio::time::timeout;

pub struct ScanResult {
    pub source: PathBuf,
    pub headers: HashSet<PathBuf>,
}

/// Runs clang++ -M on a .cpp file to get its full transitive header list.
pub async fn scan_dependencies(
    source: &PathBuf,
    compiler: &str,
    flags: &[String],
) -> anyhow::Result<ScanResult> {
    let scan_future = Command::new(compiler)
        .arg("-M")
        .arg("-MG")
        .args(flags)
        .arg(source)
        .output();

    // 30 second timeout — if the compiler hangs, we bail out
    let output = timeout(Duration::from_secs(30), scan_future)
        .await
        .map_err(|_| anyhow::anyhow!(
            "dependency scan timed out after 30s for {}",
            source.display()
        ))??;

    if !output.status.success() {
        anyhow::bail!(
            "dependency scan failed for {}: {}",
            source.display(),
            String::from_utf8_lossy(&output.stderr)
        );
    }

    let text = String::from_utf8(output.stdout)?;
    let headers = parse_make_deps(&text, source);

    Ok(ScanResult {
        source: source.clone(),
        headers,
    })
}

/// Parses the Makefile-style dependency output from clang++ -M.
/// Format: "foo.o: foo.cpp bar.h \\\n  baz.h util.h"
fn parse_make_deps(output: &str, source: &PathBuf) -> HashSet<PathBuf> {
    let after_colon = match output.split_once(':') {
        Some((_, rest)) => rest,
        None => return HashSet::new(),
    };

    after_colon
        .split_whitespace()
        .filter(|s| *s != "\\")
        .map(PathBuf::from)
        .filter(|p| p != source)
        .filter(|p| {
            matches!(
                p.extension().and_then(|e| e.to_str()),
                Some("h") | Some("hpp") | Some("hxx")
            )
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_make_deps_basic() {
        let source = PathBuf::from("foo.cpp");
        let output = "foo.o: foo.cpp bar.h baz.h";
        let headers = parse_make_deps(output, &source);

        assert!(headers.contains(&PathBuf::from("bar.h")));
        assert!(headers.contains(&PathBuf::from("baz.h")));
        assert!(!headers.contains(&PathBuf::from("foo.cpp")));
    }

    #[test]
    fn test_parse_make_deps_with_continuation() {
        let source = PathBuf::from("foo.cpp");
        let output = "foo.o: foo.cpp bar.h \\\n  baz.h \\\n  util.hpp";
        let headers = parse_make_deps(output, &source);

        assert!(headers.contains(&PathBuf::from("bar.h")));
        assert!(headers.contains(&PathBuf::from("baz.h")));
        assert!(headers.contains(&PathBuf::from("util.hpp")));
    }

    #[test]
    fn test_parse_make_deps_empty() {
        let source = PathBuf::from("foo.cpp");
        let output = "foo.o: foo.cpp";
        let headers = parse_make_deps(output, &source);
        assert!(headers.is_empty());
    }

    #[test]
    fn test_parse_make_deps_no_colon() {
        let source = PathBuf::from("foo.cpp");
        let output = "malformed output with no colon";
        let headers = parse_make_deps(output, &source);
        assert!(headers.is_empty());
    }

    #[test]
    fn test_parse_make_deps_filters_non_headers() {
        let source = PathBuf::from("foo.cpp");
        // .o files and other non-header files should be filtered out
        let output = "foo.o: foo.cpp bar.h something.o other.txt";
        let headers = parse_make_deps(output, &source);

        assert!(headers.contains(&PathBuf::from("bar.h")));
        assert!(!headers.contains(&PathBuf::from("something.o")));
        assert!(!headers.contains(&PathBuf::from("other.txt")));
    }
}