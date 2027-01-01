#!/usr/bin/env bash
# Generate a CycloneDX 1.5 JSON SBOM for the runtime dependency set.
# Fails closed if a dependency is absent from the reviewed license allowlist.
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(cd "${script_dir}/.." && pwd)"
cd "${repo_root}"

output_path="${1:-target/release/sbom.cdx.json}"
if [[ $# -gt 0 ]]; then
  shift
fi
mkdir -p "$(dirname "${output_path}")"

deps_file="$(mktemp)"
tmp_output="$(mktemp)"
trap 'rm -f "${deps_file}" "${tmp_output}"' EXIT

mvn --batch-mode --no-transfer-progress -q dependency:list \
  -DincludeScope=runtime \
  -DoutputFile="${deps_file}" \
  -DappendOutput=false "$@"

component_version="$(awk '
  /<artifactId>recoveryguard<\/artifactId>/ { found=1; next }
  found && /<version>/ {
    gsub(/.*<version>|<.version>.*/, "");
    gsub(/[[:space:]]/, "");
    print;
    exit
  }' pom.xml)"
if [[ -z "${component_version}" ]]; then
  echo "Could not determine project version from pom.xml" >&2
  exit 1
fi
generated_at="$(date -u +%Y-%m-%dT%H:%M:%SZ)"

{
  printf '{\n'
  printf '  "bomFormat": "CycloneDX",\n'
  printf '  "specVersion": "1.5",\n'
  printf '  "version": 1,\n'
  printf '  "metadata": {\n'
  printf '    "timestamp": "%s",\n' "${generated_at}"
  printf '    "tools": [\n'
  printf '      {\n'
  printf '        "vendor": "RecoveryGuard",\n'
  printf '        "name": "scripts/generate-sbom.sh",\n'
  printf '        "version": "1"\n'
  printf '      }\n'
  printf '    ],\n'
  printf '    "component": {\n'
  printf '      "type": "application",\n'
  printf '      "bom-ref": "pkg:maven/com.recoveryguard/recoveryguard@%s",\n' "${component_version}"
  printf '      "group": "com.recoveryguard",\n'
  printf '      "name": "recoveryguard",\n'
  printf '      "version": "%s",\n' "${component_version}"
  printf '      "licenses": [ { "license": { "id": "Apache-2.0" } } ]\n'
  printf '    }\n'
  printf '  },\n'
  printf '  "components": [\n'
  awk '
    BEGIN {
      licenses["org.slf4j:slf4j-simple"] = "MIT";
      licenses["org.slf4j:slf4j-api"] = "MIT";
      licenses["org.xerial:sqlite-jdbc"] = "Apache-2.0";
      licenses["at.yawk.lz4:lz4-java"] = "Apache-2.0";
      licenses["org.xerial.snappy:snappy-java"] = "Apache-2.0";
      licenses["com.fasterxml.jackson.core:jackson-databind"] = "Apache-2.0";
      licenses["com.fasterxml.jackson.core:jackson-annotations"] = "Apache-2.0";
      licenses["com.fasterxml.jackson.core:jackson-core"] = "Apache-2.0";
      licenses["com.fasterxml.jackson.datatype:jackson-datatype-jsr310"] = "Apache-2.0";
      licenses["com.fasterxml.jackson.dataformat:jackson-dataformat-yaml"] = "Apache-2.0";
      licenses["org.apache.kafka:kafka-clients"] = "Apache-2.0";
      licenses["com.github.luben:zstd-jni"] = "BSD-2-Clause";
      licenses["com.networknt:json-schema-validator"] = "Apache-2.0";
      licenses["com.ethlo.time:itu"] = "Apache-2.0";
      licenses["org.yaml:snakeyaml"] = "Apache-2.0";
      first = 1;
    }
    /^[[:space:]]+[A-Za-z0-9_.-]+:[A-Za-z0-9_.-]+:jar:/ {
      line = $0;
      sub(/^[[:space:]]+/, "", line);
      split(line, parts, ":");
      group = parts[1];
      artifact = parts[2];
      version = parts[4];
      scope = parts[5];
      key = group ":" artifact;
      if (!(key in licenses)) {
        print "Unreviewed dependency not in license allowlist: " key ":" version > "/dev/stderr";
        failed = 1;
        exit 1;
      }
      if (!first) {
        print ",";
      }
      first = 0;
      printf "    {\n";
      printf "      \"type\": \"library\",\n";
      printf "      \"bom-ref\": \"pkg:maven/%s/%s@%s\",\n", group, artifact, version;
      printf "      \"group\": \"%s\",\n", group;
      printf "      \"name\": \"%s\",\n", artifact;
      printf "      \"version\": \"%s\",\n", version;
      printf "      \"scope\": \"%s\",\n", (scope == "runtime" ? "optional" : "required");
      printf "      \"purl\": \"pkg:maven/%s/%s@%s\",\n", group, artifact, version;
      printf "      \"licenses\": [ { \"license\": { \"id\": \"%s\" } } ]\n", licenses[key];
      printf "    }";
    }
    END {
      if (failed) exit 1;
      printf "\n  ]\n}\n";
    }
  ' "${deps_file}"
} > "${tmp_output}"

mv "${tmp_output}" "${output_path}"
echo "SBOM written: ${output_path}"
