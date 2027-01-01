#!/usr/bin/env bash
# Build a local release candidate with SBOM, checksums, and provenance.
# This does not sign or publish artifacts; follow docs/release-policy.md.
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd "${script_dir}/.." && pwd)"
cd "${repo_root}"

mvn --batch-mode --no-transfer-progress clean verify

version="$(awk '
  /<artifactId>recoveryguard<\/artifactId>/ { found=1; next }
  found && /<version>/ {
    gsub(/.*<version>|<.version>.*/, "");
    gsub(/[[:space:]]/, "");
    print;
    exit
  }' pom.xml)"
if [[ -z "${version}" ]]; then
  echo "Could not determine project version from pom.xml" >&2
  exit 1
fi

release_dir="target/release"
mkdir -p "${release_dir}"
jar_path="${release_dir}/recoveryguard-${version}.jar"
cp "target/recoveryguard-${version}.jar" "${jar_path}"
bash scripts/generate-sbom.sh "${release_dir}/sbom.cdx.json"

(
  cd "${release_dir}"
  sha256sum "recoveryguard-${version}.jar" "sbom.cdx.json" > SHA256SUMS
)

source_revision="${GITHUB_SHA:-$(git rev-parse HEAD 2>/dev/null || echo unknown)}"
source_ref="${GITHUB_REF_NAME:-$(git branch --show-current 2>/dev/null || echo unknown)}"
{
  printf 'product=recoveryguard\n'
  printf 'version=%s\n' "${version}"
  printf 'source_revision=%s\n' "${source_revision}"
  printf 'source_ref=%s\n' "${source_ref}"
  printf 'built_at_utc=%s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  printf 'java_version=%s\n' "$(java -version 2>&1 | head -n 1)"
  printf 'maven_version=%s\n' "$(mvn --version 2>&1 | head -n 1)"
  printf 'build_command=mvn --batch-mode --no-transfer-progress clean verify\n'
  printf 'workflow_run=%s/%s/actions/runs/%s\n' "${GITHUB_SERVER_URL:-https://github.com}" "${GITHUB_REPOSITORY:-KrishCodesw/recoveryguard}" "${GITHUB_RUN_ID:-local}"
  printf 'signed=false\n'
  printf 'artifact=recoveryguard-%s.jar\n' "${version}"
  printf 'sbom=sbom.cdx.json\n'
  printf 'checksums=SHA256SUMS\n'
} > "${release_dir}/PROVENANCE.txt"

echo "Release candidate prepared in ${release_dir}"
ls -l "${release_dir}"
