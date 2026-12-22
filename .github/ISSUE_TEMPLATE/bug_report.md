---
name: Bug report
about: Report a reproducible bug in Poldrix
labels: bug
---

## What happened

A clear description of the problem and what you expected instead.

## Environment

- Poldrix release / commit:
- Host OS and RAM (e.g. Ubuntu 24.04, 16 GB):
- Certificate mode (`dns:<provider>`, `http`, or `manual`):

## Steps to reproduce

1. ...
2. ...

## Logs / Redacted Diagnostic Output

Run this one-command redacted diagnostic from your `poldrix/` directory and paste the output below (it automatically strips passwords, tokens, and emails):

```bash
(
  echo "=== POLDRIX DIAGNOSTIC (REDACTED) ==="
  echo "Git: $(git describe --tags --always 2>/dev/null || echo unknown)"
  uname -a
  free -m | head -n 2
  df -h / /var/lib/docker 2>/dev/null | awk '!seen[$0]++'
  echo "--- poldrix check ---"
  ./poldrix check 2>&1 || true
  echo "--- containers ---"
  docker ps -a --format '{{.Names}}\t{{.Status}}\t{{.Image}}' | sort
  for c in $( { docker ps -a --filter health=unhealthy --format '{{.Names}}'; docker ps -a --filter status=exited --format '{{.Names}} {{.Status}}' | grep -v 'Exited (0)' | cut -d' ' -f1; } | sort -u); do
    echo "--- logs: $c (last 25) ---"
    docker logs --tail 25 "$c" 2>&1 || true
  done
) | sed -E \
  -e 's#(://[^:/@[:space:]]*):[^@/[:space:]]+@#\1:[REDACTED]@#g' \
  -e 's/eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+(\.[A-Za-z0-9_-]*)*/[REDACTED_TOKEN]/g' \
  -e 's/(Bearer|Basic) +[A-Za-z0-9._~+/=-]+/\1 [REDACTED]/gi' \
  -e 's/(PASSWORD|PASSWD|SECRET|TOKEN|KEY|AUTH)("?[[:space:]]*[=:][[:space:]]*)"([^"\\]|\\.)*"/\1\2"[REDACTED]"/gi' \
  -e "s/(PASSWORD|PASSWD|SECRET|TOKEN|KEY|AUTH)('?[[:space:]]*[=:][[:space:]]*)'[^']*'/\1\2'[REDACTED]'/gi" \
  -e 's/(PASSWORD|PASSWD|SECRET|TOKEN|KEY|AUTH)([=: ]+)[^[:space:]"'"'"',}]+/\1\2[REDACTED]/gi' \
  -e 's/(sk-|ghp_|gho_|pk1_)[A-Za-z0-9_-]+/[REDACTED_TOKEN]/g' \
  -e 's/[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}/[REDACTED_EMAIL]/g'
```

*(Double-check the output before posting to ensure no private hostnames or sensitive values remain.)*
