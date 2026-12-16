#!/usr/bin/env bash
# Give Gradle the key that signs the Maven artifacts.
# Reads GRADLE_PROPERTIES and SECRET_KEY_RING. Without them it makes a throwaway key, for dry runs.
set -euo pipefail

umask 077
mkdir -p ~/.gradle
properties=~/.gradle/gradle.properties
ring=~/.gradle/secring.gpg

if [ -n "${GRADLE_PROPERTIES:-}" ] && [ -n "${SECRET_KEY_RING:-}" ]; then
  tr -d '\r' <<< "$GRADLE_PROPERTIES" | { grep -E '^signing\.(keyId|password) *=' || true; } > "$properties"
  base64 -d <<< "$SECRET_KEY_RING" > "$ring"
  if [ "$(grep -c '^signing\.' "$properties")" -ne 2 ]; then
    echo "::error::RELEASE_GRADLE_PROPERTIES needs signing.keyId and signing.password"
    exit 1
  fi
else
  echo "::notice::Signing with a throwaway key, because the release key isn't available."
  GNUPGHOME=$(mktemp -d)
  export GNUPGHOME
  gpg --batch --quiet --passphrase '' --quick-generate-key 'Sparkling Water dry run' rsa3072 sign 1d
  gpg --batch --quiet --export-secret-keys > "$ring"
  id=$(gpg --batch --list-secret-keys --with-colons | awk -F: '/^sec/ {print substr($5, 9)}')
  printf 'signing.keyId=%s\nsigning.password=\n' "$id" > "$properties"
  rm -rf "$GNUPGHOME"
fi
echo "signing.secretKeyRingFile=$ring" >> "$properties"
