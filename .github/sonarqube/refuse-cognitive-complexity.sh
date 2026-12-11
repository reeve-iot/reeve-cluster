#!/usr/bin/env bash
set -euo pipefail

report=.sonarqube/out/.sonar/report-task.txt
task=$(sed -n 's/^ceTaskId=//p' "$report" 2>/dev/null || true)
if [[ -z "$task" ]]; then
  echo "No SonarQube Cloud task id in $report; the analysis did not upload, so the complexity limit cannot be checked." >&2
  exit 1
fi
api=https://sonarcloud.io/api

status=PENDING
for _ in $(seq 1 60); do
  status=$(curl -fsS -u "$SONAR_TOKEN:" "$api/ce/task?id=$task" | jq -r .task.status)
  case "$status" in
    SUCCESS) break ;;
    FAILED | CANCELED) echo "The SonarQube Cloud analysis ended as $status." >&2; exit 1 ;;
    *) ;;
  esac
  sleep 5
done
if [[ "$status" != SUCCESS ]]; then
  echo "The SonarQube Cloud analysis did not finish in five minutes; run the job again." >&2
  exit 1
fi

if [[ -n "${PR_NUMBER:-}" ]]; then scope="pullRequest=$PR_NUMBER"; else scope="branch=$BRANCH"; fi
rules=csharpsquid:S3776,typescript:S3776,javascript:S3776,python:S3776,go:S3776
issues=$(curl -fsS -u "$SONAR_TOKEN:" \
  "$api/issues/search?componentKeys=$SONAR_PROJECT&$scope&rules=$rules&issueStatuses=OPEN,CONFIRMED&ps=100")
count=$(jq -r .total <<<"$issues")
if [[ "$count" -gt 0 ]]; then
  echo "Methods above the cognitive complexity limit of 15 (S3776). Split them before merging:" >&2
  jq -r '.issues[] | "  \(.component | split(":")[1]):\(.line) \(.message)"' <<<"$issues" >&2
  exit 1
fi
echo "No method is above the cognitive complexity limit of 15."
