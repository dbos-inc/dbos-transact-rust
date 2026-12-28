#!/usr/bin/env bash
set -eu

rules="$PWD/crates/dbos/workflow-lints/clippy.toml"
fixture=$(mktemp -d)
trap 'rm -rf "$fixture"' EXIT
cd "$fixture"
mkdir src
cp "$rules" clippy.toml
cat > Cargo.toml <<'EOF'
[package]
name = "workflow-lints"
version = "0.0.0"
edition = "2024"

[features]
invalid = []

[dependencies]
tokio = { version = "1", features = ["macros", "time"] }
EOF
cat > src/lib.rs <<'EOF'
#![cfg_attr(feature = "invalid", deny(clippy::disallowed_macros, clippy::disallowed_methods))]
#![cfg_attr(not(feature = "invalid"), allow(clippy::disallowed_macros, clippy::disallowed_methods))]

pub async fn workflow() {
    tokio::select! { _ = std::future::ready(()) => {} }
    tokio::time::timeout(std::time::Duration::ZERO, std::future::ready(())).await.unwrap();
}

EOF

cargo clippy --offline
if cargo clippy --offline --features invalid > diagnostics 2>&1; then
    echo "Expected Clippy to reject both workflow calls"
    exit 1
fi
grep -Fq 'error: use of a disallowed macro' diagnostics
grep -Fq 'error: use of a disallowed method' diagnostics
