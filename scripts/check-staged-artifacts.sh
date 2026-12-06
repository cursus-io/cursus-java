#!/usr/bin/env bash
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
smoke="$(mktemp -d)"
trap 'rm -f "$smoke/settings.gradle" "$smoke/build.gradle"; rmdir "$smoke"' EXIT

export CURSUS_STAGING_DIRECTORY="$root/build/central-staging"
export CURSUS_STAGING_VERSION
CURSUS_STAGING_VERSION="$(sed -n 's/^version=//p' "$root/gradle.properties")"
if [[ "${1:-}" != --staged ]]; then
  if [[ "$CURSUS_STAGING_VERSION" != *-SNAPSHOT ]]; then
    CURSUS_STAGING_VERSION="$CURSUS_STAGING_VERSION-SNAPSHOT"
  fi
  "$root/gradlew" -p "$root" "-Pversion=$CURSUS_STAGING_VERSION" \
    :cursus-client:publishMavenJavaPublicationToCentralBundleRepository \
    :cursus-spring-boot-starter:publishMavenJavaPublicationToCentralBundleRepository
fi

echo "rootProject.name = 'cursus-external-consumer'" > "$smoke/settings.gradle"
cat > "$smoke/build.gradle" <<'GRADLE'
plugins { id 'java' }

repositories {
    maven { url = uri(System.getenv('CURSUS_STAGING_DIRECTORY')) }
    mavenCentral()
}

dependencies {
    implementation "io.github.cursus-io:cursus-spring-boot-starter:${System.getenv('CURSUS_STAGING_VERSION')}"
}

tasks.register('verifyArtifacts') {
    doLast {
        def jars = configurations.runtimeClasspath.files*.name
        assert jars.any { it.startsWith('cursus-spring-boot-starter-') }
        assert jars.any { it.startsWith('cursus-client-') }
        assert jars.any { it.startsWith('spring-boot-autoconfigure-') }
    }
}
GRADLE

"$root/gradlew" -p "$smoke" --project-cache-dir "$root/.gradle/artifact-smoke" verifyArtifacts
