# Installing Poldrix

Poldrix runs as one Docker Compose stack on one Linux server. `./poldrix setup` asks what it needs, checks the server
and DNS, writes `.env`, starts everything and waits until it's ready. This page explains the questions and what to do
when a check fails. Day-to-day running (upgrades, backups, admins) is in [operate.md](operate.md).
Your situation off the straight road (DNS on Windows Server, mail through Microsoft 365, your own certificate,
no internet access, a proxy in front): [install-your-way.md](install-your-way.md).

## Quick evaluation (no domain, no DNS API, no Ollama required)

Want to try Poldrix on a local 16 GB Ubuntu VM without buying a domain or configuring Let's Encrypt first?

```bash
git clone https://github.com/poldrix-org/poldrix.git && cd poldrix
bash scripts/setup-host.sh
# log out and in again (or run: newgrp docker)
./poldrix setup --try
```

`--try` detects your VM's IP, uses wildcard DNS (`<ip>.sslip.io` — a neutral public IP-DNS service — or falls back automatically to `poldrix.local` if your router blocks DNS rebinding), generates a **per-install, 30-day, name-constrained local evaluation CA** (private keys stay `0600` on the host, never inside images, and internal TLS verification stays fully enabled), and skips mail and Ollama.

- **No Ollama / GPU required:** Connect Anthropic (Claude), OpenAI, or any OpenAI-compatible API key later in Studio (**Configuration › AI**, [ai-models.md](ai-models.md)), or connect Claude Code / Claude Desktop / Cursor directly to Poldrix's 300+ MCP tools ([mcp.md](mcp.md)).
- **Browser sign-in:** Import `.poldrix-local-ca/local-ca.crt` into your browser/OS trust store for green HTTPS and Passkeys, or click through the evaluation certificate warning and choose **Authenticator App (TOTP)** as your 2FA.
- **Going to a permanent platform:** See [going-to-production.md](going-to-production.md) for the exact steps to add your own domain, Let's Encrypt SSL, mail, AI, backups, and team directory (including how to graduate **in place** by passing `--try --domain data.example.com`, or cleanly move off `<ip>.sslip.io`).

## What you need (production)

| | |
|---|---|
| A server | Linux (tested on Ubuntu 24.04 and 26.04), 4 cores or more, **16 GB of memory or more** (the platform itself takes about 10; 16 GB is for trying it out or a small team, 32 GB for real use), **60 GB free for Docker plus your data (100 GB+ disk recommended)**. A VM is fine. |
| Docker | Docker Engine with the Compose plugin **2.23.1 or newer**; also `python3`, `openssl` and `curl`. On Ubuntu, `scripts/setup-host.sh` installs Docker and the tools (below). |
| A domain | A name you control, e.g. `data.example.com`. Studio is served at `https://data.example.com`, every other service at `https://<service>.data.example.com`. |
| DNS | An A record for the name **and** one for `*.` the name, both pointing at the server. |
| Ports | 80 and 443 reachable from your users (80 also from the internet for `http` certificates); 9093 for Kafka clients outside the server, if you use eventstreams from outside. |
| Mail (optional) | An SMTP server (or a Resend key) for invitations, password resets and alerts. Without it, invitations show a temporary password instead. |

## Install

```bash
git clone https://github.com/poldrix-org/poldrix.git && cd poldrix
scripts/setup-host.sh --auto-updates   # Ubuntu: Docker, and nightly security updates (leave the flag out to run them yourself)
# log out and in again (the docker group), and reboot if it says so
./poldrix setup
```

`scripts/setup-host.sh` prepares an Ubuntu server: it installs Docker CE with the Compose plugin from Docker's own
repository and adds you to the `docker` group. With `--auto-updates` it also sets up nightly Ubuntu security updates
with a reboot when one needs it; Docker's own packages are held back from those updates
([operate.md](operate.md#the-servers-own-updates)). It installs the pending security updates at once and says when
they need a reboot. Log in again afterwards, so the
`docker` group applies.

Run `./poldrix setup` on the server itself, as a user that may use Docker. It asks:

1. **The domain**: `data.example.com`. It can't be changed later: choose the one you'll keep.
2. **The first admin**: a user name (default `admin`) and their email address. Their first password is shown at the
   end; at the first sign-in they choose a new one and a second factor (a passkey or an authenticator app).
3. **Certificates** (below).
4. **Mail** (below): none, Resend, or any SMTP server.
5. **AI** (optional): no Ollama or GPU server is required — press Enter to skip, then add Anthropic (Claude), OpenAI, or any OpenAI-compatible key in Studio (**Configuration › AI**), or point Claude Code / Claude Desktop / Cursor directly at Poldrix's 300+ MCP tools. If you do run an Ollama server on your network, you can supply its URL here.

Then it checks the server and DNS, puts the firewall for people's code in place (it asks for your `sudo` password, also for the [compressed swap](operate.md#sizing);
[operate.md](operate.md#the-firewall-for-peoples-code)), starts the stack (the first start downloads the images:
several GB) and waits until every part answers, typically 5 to 15 minutes. It ends with the address and the first
admin's password. Without that firewall it doesn't start the stack: notebooks and pipeline runs would reach your
network and the server from their first minute.

Every question has a flag, for a scripted install: `./poldrix help` lists them; `--yes` takes flags, earlier answers
and defaults without asking. Rerunning `./poldrix setup` keeps every secret and earlier answer: that's how you change
the mail or certificate settings later. `./poldrix check` runs only the checks.

## DNS

Two records, both to the server's public address (or its LAN address, for an internal installation):

```
data.example.com.      A   203.0.113.10
*.data.example.com.    A   203.0.113.10
```

Most providers call the second a "wildcard" record: name `*.data` in the zone `example.com`. Behind NAT, point them
at the router's public address and forward ports 80 and 443 (the check then says the name points elsewhere: that's
fine). With split DNS (internal names only), `--skip-dns-check` starts anyway.

## Certificates

Poldrix's edge (Traefik) gets certificates from Let's Encrypt and renews them, in one of three ways:

| Mode | Use it when | What it needs |
|---|---|---|
| `dns:<provider>` (recommended) | your DNS provider has an API | the provider's API credentials; one wildcard certificate covers every service, and the server needn't be reachable from the internet |
| `http` | no DNS API | port 80 open to the internet; a certificate per service name (a dozen, plus kafka and each published app). Each person's notebook server can't have its own name in this mode |
| `manual` | your company's own certificate | a **publicly trusted** certificate for the name and `*.` the name: `fullchain.pem` and `privkey.pem` in `/etc/poldrix/tls` (or `--tls-cert-dir`); you renew it |

The DNS providers Poldrix knows the credentials of:

| Provider | `--tls` | Credentials (`--tls-var KEY=VALUE`) |
|---|---|---|
| Cloudflare | `dns:cloudflare` | `CF_DNS_API_TOKEN` (a token with Zone:DNS:Edit on the zone) |
| AWS Route 53 | `dns:route53` | `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_REGION`, optionally `AWS_HOSTED_ZONE_ID` |
| DigitalOcean | `dns:digitalocean` | `DO_AUTH_TOKEN` |
| Porkbun | `dns:porkbun` | `PORKBUN_API_KEY`, `PORKBUN_SECRET_API_KEY` (API access switched on for the domain) |

Any other provider [Traefik supports](https://doc.traefik.io/traefik/https/acme/#providers) works too: give its name
and name its variables first, e.g. `--tls dns:hetzner --tls-vars HETZNER_API_KEY --tls-var HETZNER_API_KEY=…`.

A manual certificate must be trusted by browsers *and* by the platform's own services, which call each other by these
names: a certificate from a private company CA isn't enough.

## Mail

| Choice | Settings |
|---|---|
| none | invitations show a temporary password to the person inviting; no password-reset mails or alerts. Studio's Status page says what's off. |
| Resend | `--mail resend --resend-key re_…`: a sending-only key for your domain |
| SMTP | `--mail smtp --smtp-host smtp.example.com --smtp-port 587 --smtp-security starttls --smtp-user … --smtp-password …` (`ssl` is port 465, `none` an unencrypted relay on your network) |

`--mail-from` sets the sender (default `noreply@<domain>`); your mail provider must allow it (SPF/DKIM for the domain).
Studio's Status page has a **Send a test email** button: use it after the install, not at the first password reset.

## After the install

- Sign in at `https://<domain>` as the first admin and invite people (Configuration › People).
- Set up backups: `./poldrix backups setup` (any folder, S3-compatible store, SFTP or restic server; [backup.md](backup.md)).
- `./poldrix harden` checks, from inside the notebook and pipeline networks, that the firewall keeping people's code
  off your internal network works; allow what they may reach under Configuration › Gateway
  ([operate.md](operate.md#the-firewall-for-peoples-code)). Setup installed that firewall already, before the stack
  started: without it nothing starts. `--no-firewall` skips it, only for a host that keeps notebooks and pipeline runs
  off the network and off the server some other way.

## When a check fails

| It says | Do this |
|---|---|
| `<domain> doesn't resolve` / `*.<domain> doesn't resolve` | Add the two A records. New records can take minutes (sometimes an hour) to be visible: `getent hosts check.<domain>` on the server shows what it sees. |
| `points to …, not to an address of this host` | Fine behind NAT with port forwarding; otherwise the records point at the wrong server. |
| `port 80 is taken` / `443` / `9093` | Another web server (nginx, Apache, Caddy) holds the port: stop it, or run Poldrix on its own server. `ss -ltnp 'sport = :80'` shows which. |
| `Docker Compose 2.x: 2.23.1 or newer is needed` | Install Docker from Docker's own repository (`scripts/setup-host.sh` on Ubuntu), not the distribution's older package. |
| `… GB of memory` | Below 8 GB it won't run; 8–16 GB runs with little room for notebooks, pipelines and ML training. |
| `not ready in 15 minutes` | `docker compose -p poldrix ps -a` shows what isn't running; `scripts/logs.sh <service>` its log. A first start on a slow connection may only need more time: `./poldrix setup` again waits again. |

Certificates:

- **Pages say the certificate isn't trusted, right after the install**: Let's Encrypt can take a minute or two;
  until then Traefik serves its own placeholder certificate. `scripts/logs.sh traefik` shows the attempts.
- **`dns:` mode errors** in Traefik's log (`acme: error presenting token`, `unauthorized`): the API credentials can't
  write the zone, or the provider needs API access switched on for this domain.
- **`http` mode errors** (`Timeout during connect`, `Connection refused`): Let's Encrypt can't reach port 80 from the
  internet (firewall, NAT without forwarding, a cloud security group).
- **Rate limits**: Let's Encrypt issues at most 5 identical certificates a week and 50 per domain. Reinstalling
  repeatedly from scratch (deleting the `traefik` volume each time) runs into them; a rerun of `./poldrix setup`
  keeps the certificates. In `http` mode each service has its own certificate, so a few reinstalls reach the limit
  sooner: try with `dns:` if you can.
