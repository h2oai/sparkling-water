#!/usr/bin/env bash
# Upload a bundle to the Central Portal and wait until it's validated.
# It isn't public until someone publishes it at https://central.sonatype.com/publishing.
# Reads CENTRAL_PORTAL_BEARER_TOKEN. Usage: publish_maven_central.sh BUNDLE NAME
set -euo pipefail

api=https://central.sonatype.com/api/v1/publisher
auth="Authorization: Bearer $CENTRAL_PORTAL_BEARER_TOKEN"

id=$(curl -fsS --retry 3 -H "$auth" -F "bundle=@$1" "$api/upload?name=$2&publishingType=USER_MANAGED")
for _ in $(seq 120); do
  status=$(curl -fsS --retry 5 -X POST -H "$auth" "$api/status?id=$id")
  case "$(jq -r .deploymentState <<< "$status")" in
    VALIDATED)
      echo "Maven Central: $2 is validated. Publish it at https://central.sonatype.com/publishing." >> "$GITHUB_STEP_SUMMARY"
      exit 0 ;;
    FAILED)
      jq .errors <<< "$status"
      exit 1 ;;
  esac
  sleep 15
done
echo "::error::Maven Central didn't validate $2 in 30 minutes"
exit 1
