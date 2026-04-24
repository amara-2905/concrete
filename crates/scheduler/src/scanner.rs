use std::collections::HashSet;
use std::path::PathBuf;
use std::time::Duration;
use tokio::process::Command;
use tokio::time::timeout;

pub struct ScanResult {
    pub source: PathBuf,
    pub headers: HashSet<PathBuf>,
}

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
