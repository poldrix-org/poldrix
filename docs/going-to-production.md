# Going from `--try` to a Permanent Platform

`./poldrix setup --try` gets the entire Poldrix stack running on a 16 GB Linux server in about ten minutes with **no domain name, no SSL certificate provider, no outgoing mail, and no Ollama server**.

When you're ready to turn that evaluation into a permanent platform for yourself or your team, this guide walks through every piece you add — and points straight to the deeper reference docs already in this repository.

---

## First: Did you install with a throwaway address or your real domain?

Poldrix's platform address (`DOMAIN`) is embedded into Keycloak OIDC clients, Superset links, signed tokens, and backups, so **`./poldrix setup` does not rename a running installation's domain in place** ([operate.md](operate.md#changing-settings)). Choose whichever path matches how you ran `--try`:

### Path A — You ran `./poldrix setup --try` (no domain: `<ip>.sslip.io` or `poldrix.local`)

Treat `<ip>.sslip.io` / `poldrix.local` as a disposable 30-day sandbox. To move onto your permanent domain (e.g., `data.example.com`):

1. **Keep any work you built during evaluation:** In Poldrix Studio, open each workspace you want to keep and export it (**Workspace → Export bundle**, or push it via **Git sync**). Bundles carry your notebooks, pipelines, SQL queries, dataflows, semantic models, reports, and data quality checks.
2. **Point two DNS records at your server** (can be internal LAN IPs if you use DNS-01):
   ```text
   data.example.com.    A   <server-ip>
   *.data.example.com.  A   <server-ip>
   ```
3. **Reset the evaluation stack and run permanent setup** (or install fresh on your permanent server):
   ```bash
   docker compose -p poldrix down -v && docker volume rm -f poldrix-nb-local-ca && rm -rf .env .poldrix-local-ca
   ./poldrix setup
   ```
   Answer the prompts with your permanent domain (`data.example.com`), certificate route (`dns:<provider>`, `http`, or `manual`), mail (`resend`, `smtp`, or `none`), and optional Ollama URL (press Enter to skip).
4. **Import your workspace bundle(s)** back into Studio, then finish Steps 1–5 below.

### Path B — You already gave your real domain (`./poldrix setup --try --domain data.example.com`)

Because the hostname stays identical, you can graduate **100% in place without losing any users, tables, or workspaces**! Simply run Steps 1–5 below.

---

## Step 1: Switch from the 30-day local CA to real SSL certificates

Rerunning `./poldrix setup` keeps all secrets, data, and earlier answers — it only updates what you change:

- **Recommended (wildcard cert via DNS API — works even on private/LAN-only servers with port 80 closed):**
  ```bash
  ./poldrix setup --tls dns:cloudflare   # or dns:route53, dns:porkbun, dns:digitalocean, dns:hetzner, ...
  ```
- **No DNS API (port 80 reachable from the internet):**
  ```bash
  ./poldrix setup --tls http
  ```
- **Your own publicly trusted wildcard certificate:**
  ```bash
  ./poldrix setup --tls manual --tls-cert-dir /etc/poldrix/tls
  ```

See [install.md](install.md#certificates) and [install-your-way.md](install-your-way.md) (Windows Server / BIND RFC 2136, subdomain delegation, reverse proxies).

---

## Step 2: Add outgoing mail (invitations, password resets & alerts)

Without mail, Poldrix still works (invitations display a one-time password). To send invitations, password resets, report subscriptions, and platform health alerts automatically, rerun setup:

```bash
./poldrix setup --mail resend --resend-key re_... --mail-from noreply@data.example.com
# or any SMTP relay (Microsoft 365, Google Workspace, Amazon SES, Postmark, local relay):
./poldrix setup --mail smtp --smtp-host smtp.example.com --smtp-port 587 --smtp-security starttls --mail-from noreply@data.example.com
```

Then click **Send a test email** on **Status › Status** in Studio. See [install.md](install.md#mail) and [install-your-way.md](install-your-way.md).

---

## Step 3: Add AI (no Ollama or GPU required)

You have **three independent ways** to use AI with Poldrix — mix and match anytime:

1. **Cloud models inside Studio (no GPU needed):** Open **Studio → Configuration › AI** and add an API key for **Anthropic (Claude)**, **OpenAI**, **Google Gemini**, **Mistral**, **Groq**, **OpenRouter**, or any OpenAI-compatible endpoint. You can assign a different model per feature and score them with built-in AI evals. See [ai-models.md](ai-models.md).
2. **External AI agents over MCP (zero API keys needed in Studio):** Create a Personal Access Token in Studio and point **Claude Code**, **Claude Desktop**, or **Cursor** at `https://<domain>/mcp` — your assistant gets 300+ Poldrix MCP tools operating strictly under your permissions and audit log. See [mcp.md](mcp.md).
3. **Self-hosted GPU / Ollama:** Add your Ollama server in **Configuration › AI** or rerun `./poldrix setup --ai-url http://<ollama-host>:11434`. See [ai-models.md](ai-models.md) and [install-your-way.md](install-your-way.md#7-ai).

---

## Step 4: Turn on encrypted backups & nightly security updates

1. **Automated encrypted backups (Restic — local disk, S3/B2/Wasabi/MinIO, SFTP, or REST):**
   ```bash
   ./poldrix backups setup
   ```
   Keep the backup encryption password **outside** this server. See [backup.md](backup.md) and [operate.md](operate.md#backups).
2. **Nightly Ubuntu security updates (optional, holds Docker back from auto-restarts):**
   ```bash
   scripts/setup-host.sh --auto-updates
   ```
3. **Verify the user-code egress firewall from the inside:**
   ```bash
   ./poldrix harden
   ```
   Allow specific private LAN databases or S3 shares under **Studio → Configuration › Gateway**. See [operate.md](operate.md#the-firewall-for-peoples-code).

---

## Step 5: Invite your team (or connect your identity provider)

- **Built-in accounts (mandatory 2FA):** Invite people under **Studio → Configuration › People** ([onboarding.md](onboarding.md)). Keep at least two platform admins.
- **Company identity provider (Okta, JumpCloud, OneLogin — OIDC + SCIM 2.0):** Rerun `./poldrix setup --sign-in scim ...`, then link existing local accounts by username with `./poldrix link-directory plan` and `./poldrix link-directory apply <check>`. See [directory.md](directory.md) and [install-your-way.md](install-your-way.md#6-sign-in).

---

## Quick Production Readiness Checklist

- [ ] Permanent domain (`data.example.com` + `*.data.example.com`) with Let's Encrypt (`dns:` or `http`) or publicly trusted `manual` certificate
- [ ] Outgoing mail tested via **Status › Status → Send a test email**
- [ ] AI configured in **Configuration › AI** and/or MCP connected (`https://<domain>/mcp`)
- [ ] Encrypted backups running (`./poldrix backups setup`) with recovery password stored off-host
- [ ] Egress firewall verified (`./poldrix harden`) and `./poldrix check` green
- [ ] At least two platform admins configured
