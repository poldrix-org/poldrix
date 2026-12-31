# Installing Poldrix your way

[install.md](install.md) is the straight road: a server with a public name, a DNS provider with an API, Let's Encrypt,
a mail service. Most organisations differ somewhere: the DNS is on Windows Server, mail goes through Microsoft 365,
certificates come from the security team, the server can't be reached from the internet, or everything goes through a
proxy. This page goes through those situations one by one and says, for each, one of three things:

- ✅ **works**: how to set it up.
- 🔧 **works with a manual step**: which step, and why.
- ⛔ **not supported yet**: what gets in the way, and the closest thing that works today.

Find your situation in the headings; everything not mentioned works as in install.md.

## 1. The server

| Situation | |
|---|---|
| ✅ A VM on Proxmox, VMware, Hyper-V, KVM | Any of them. 4 cores and 16 GB (the platform itself takes about 10) for trying it out or a small team; 8 cores and 32 GB for real use. |
| ✅ A cloud VM | AWS `m7i.xlarge`, Azure `D4s_v5`, Google Cloud `e2-standard-4` (all 4 vCPU and 16 GB), or any provider's equivalent. Open 80 and 443 (and 9093 if Kafka clients outside the server send events) in the provider's firewall or security group, not only on the server. |
| ✅ Ubuntu 24.04 or 26.04 | The tested path: `scripts/setup-host.sh` installs Docker (`--auto-updates`: and nightly security updates). |
| 🔧 Debian, RHEL, Rocky, AlmaLinux, another distribution | Install Docker Engine and the Compose plugin **from Docker's own repository** (docs.docker.com/engine/install: the distribution's own `docker` package is usually too old), plus `python3`, `openssl` and `curl`; add your user to the `docker` group; then `./poldrix setup`. `setup-host.sh` is Ubuntu-only, so set up the operating system's updates your usual way. With SELinux enforcing (RHEL family), Docker's own SELinux policy package is needed; this combination is less tested: run `./poldrix check` and tell us what it says. |
| 🔧 Docker's data on another disk | The platform's data lives in Docker volumes. Put Docker's data root on the big disk **before** the install: `/etc/docker/daemon.json` with `{"data-root": "/data/docker"}`, then `sudo systemctl restart docker`. |
| 🔧 Some of the server's cores are for something else | The eventhouse (RisingWave) runs on four cores, the first four the host lets Docker use; `RISINGWAVE_CPUSET` in `.env` names others (`2-5`). Fewer than 4 cores: setup refuses ([operate.md](operate.md#sizing)). |
| 🔧 The server or its VPN uses `10.231.66.0/24` | Studio reaches the SQL databases on an internal network with that fixed range. Set `SQLDB_SUBNET` in `.env` to a free `/24` before `./poldrix setup` (or after it, then `./poldrix setup --yes`). |
| ⛔ Kubernetes, several servers | Poldrix is one Compose stack on one server, by design. Grow the server instead; backups (`./poldrix backups`) restore onto a bigger one. |

## 2. How people reach it

### ✅ On the internet

The straight road: public A records, ports 80 and 443 open.

### ✅ Only inside your network (no public access at all)

This is the most common company setup, and it works without opening anything to the internet:

1. **DNS**: the two records (`data.example.com` and `*.data.example.com`) point at the server's **internal** address.
   They can be in your internal DNS, or even in public DNS: a public record with a private address (10.x, 172.16–31.x,
   192.168.x) gives nothing away and only works inside your network.
2. **Certificates**: use a `dns:<provider>` mode (section 4). Let's Encrypt then proves you own the name through
   your DNS provider's API, never by connecting to your server, so the server stays unreachable from outside.
3. Run setup with `--skip-dns-check` if the server itself resolves the names differently from your users.

The server still needs to reach out to the internet: section 3.

### ✅ Behind a router with NAT

Point the records at the router's public address and forward 80 and 443 to the server. Setup's DNS check then says
the name points elsewhere: that's expected.

### 🔧 Behind your existing reverse proxy or load balancer

Poldrix's own edge (Traefik) ends TLS and routes by name to a dozen services, each person's notebook server and every
published app. Put your proxy in front **in TCP pass-through mode**: it forwards ports 443 (and 80, 9093) without
opening the TLS itself, and Poldrix's edge does the rest.

- HAProxy: `mode tcp` on a frontend for 443, `server poldrix 10.0.0.20:443`.
- nginx: a `stream { }` block (`listen 443; proxy_pass 10.0.0.20:443;`), not an `http { }` one.
- F5, NetScaler, cloud load balancers: a TCP/"layer 4" listener, not an HTTPS/"layer 7" one.

Have the proxy send the PROXY protocol (HAProxy `send-proxy-v2` on the server line, nginx `proxy_protocol on;`, the
"proxy protocol v2" option of a load balancer) and name it in `.env`: `EDGE_PROXY_IPS=10.0.0.5` (its address, or a
network; comma-separated), then `./poldrix setup --yes`. Without it the edge sees every visitor with the proxy's private
address, so a private network named in `ADMIN_SOURCES` (who reaches Keycloak's administration; default `none`, the
server itself only, through an SSH tunnel) lets everyone in. If your proxy can't, keep `ADMIN_SOURCES=none`, or set it
to the addresses of your administrators' network as the edge sees them.

⛔ Ending TLS on your proxy and sending plain HTTP on isn't supported yet: the platform's sign-in, notebooks and
reports need the original host names and HTTPS end to end. If your policy demands it, tell us.

## 3. What the server reaches out to

| It calls | Why | Without it |
|---|---|---|
| `ghcr.io` and Docker Hub | the images, at install and upgrade | no install; see "No internet" below |
| `github.com` | `./poldrix upgrade` (the code) | upgrade from a copy you bring yourself |
| `acme-v02.api.letsencrypt.org` | certificates in `dns:` and `http` modes | use `manual` certificates |
| your DNS provider's API | certificates in `dns:` mode | `http` or `manual` |
| your mail service | invitations, password resets, alerts | `--mail none` |
| your AI model | AI features | no AI features (everything else works) |
| PyPI | packages a platform admin approves for functions and apps | only the packages in the images |

### 🔧 Through a corporate proxy

- **Images**: Docker pulls through a proxy when the Docker daemon is told so:

  ```bash
  sudo mkdir -p /etc/systemd/system/docker.service.d
  printf '[Service]\nEnvironment="HTTPS_PROXY=http://proxy.example.com:3128"\nEnvironment="NO_PROXY=localhost,127.0.0.1"\n' \
    | sudo tee /etc/systemd/system/docker.service.d/http-proxy.conf
  sudo systemctl daemon-reload && sudo systemctl restart docker
  ```

- ⛔ **While running** (Let's Encrypt, mail, AI, PyPI), the services don't use a proxy yet. Workable today: `manual`
  certificates, a mail relay and an AI server inside your network, which need no proxy. Or allow the server direct
  access to the few addresses in the table.

### ⛔ No internet at all (air-gapped)

Not supported yet. The pieces are there: images can be carried in (`docker save` / `docker load`), certificates
can be `manual`, mail and AI can be internal. What's missing is an install that never reaches out, and a way to
bring in function packages. Tell us if you need it.

## 4. DNS and certificates

The platform needs **two DNS records** (the name and a wildcard `*.` the name) and **one certificate that covers
both**. Find your DNS situation below.

### ✅ Your DNS provider has an API: `dns:<provider>`

The best option: one wildcard certificate, renewed automatically, and no inbound access needed. Beyond the four in
install.md, these work (Traefik's ACME library, lego, does the work; its codes and variable names):

| Provider | `--tls` | Credentials |
|---|---|---|
| Azure DNS | `dns:azuredns` | `AZURE_CLIENT_ID`, `AZURE_CLIENT_SECRET`, `AZURE_TENANT_ID`; often also `AZURE_SUBSCRIPTION_ID`, `AZURE_RESOURCE_GROUP` (an app registration with DNS Zone Contributor on the zone) |
| Google Cloud DNS | `dns:gcloud` | `GCE_PROJECT` and `GCE_SERVICE_ACCOUNT_FILE` (a file: see below) |
| Hetzner | `dns:hetzner` | `HETZNER_API_TOKEN` |
| OVHcloud | `dns:ovh` | `OVH_ENDPOINT` (`ovh-eu`, `ovh-ca`), `OVH_APPLICATION_KEY`, `OVH_APPLICATION_SECRET`, `OVH_CONSUMER_KEY` |
| Gandi | `dns:gandiv5` | `GANDIV5_PERSONAL_ACCESS_TOKEN` |
| IONOS | `dns:ionos` | `IONOS_API_KEY` (`prefix.secret`) |
| TransIP | `dns:transip` | `TRANSIP_ACCOUNT_NAME`, `TRANSIP_PRIVATE_KEY_PATH` (a file) |
| Linode / Akamai | `dns:linode` | `LINODE_TOKEN` |
| Vultr | `dns:vultr` | `VULTR_API_KEY` |
| ClouDNS | `dns:cloudns` | `CLOUDNS_AUTH_ID`, `CLOUDNS_AUTH_PASSWORD` |
| deSEC (free) | `dns:desec` | `DESEC_TOKEN` |
| Infoblox | `dns:infoblox` | `INFOBLOX_HOST`, `INFOBLOX_USERNAME`, `INFOBLOX_PASSWORD`; `INFOBLOX_DNS_VIEW` if not `External` |
| GoDaddy | `dns:godaddy` | `GODADDY_API_KEY`, `GODADDY_API_SECRET`. GoDaddy only opens its DNS API to accounts with 10 or more domains: if yours hasn't, see "no API" below |
| Namecheap | `dns:namecheap` | `NAMECHEAP_API_USER`, `NAMECHEAP_API_KEY`. Namecheap's API needs an account that qualifies (spend or domain count) and your server's IP on its allow-list |

For a provider install.md doesn't list, name its variables first:

```bash
./poldrix setup --tls dns:azuredns \
  --tls-vars AZURE_CLIENT_ID,AZURE_CLIENT_SECRET,AZURE_TENANT_ID,AZURE_SUBSCRIPTION_ID,AZURE_RESOURCE_GROUP \
  --tls-var AZURE_CLIENT_ID=… --tls-var AZURE_CLIENT_SECRET=… --tls-var AZURE_TENANT_ID=… \
  --tls-var AZURE_SUBSCRIPTION_ID=… --tls-var AZURE_RESOURCE_GROUP=dns
```

**A credential that is a file** (Google's service account JSON, TransIP's private key): put the file in
`/etc/poldrix/tls/` (readable by root only is fine: `chmod 600`), and give the variable that path as the edge sees it,
`/certs/<file>`. Every lego variable also has a `_FILE` form that reads its value from a file the same way:

```bash
sudo install -m 600 dns-sa.json /etc/poldrix/tls/gcloud.json
./poldrix setup --tls dns:gcloud --tls-vars GCE_PROJECT,GCE_SERVICE_ACCOUNT_FILE \
  --tls-var GCE_PROJECT=my-project --tls-var GCE_SERVICE_ACCOUNT_FILE=/certs/gcloud.json
```

### 🔧 Your DNS is on Windows Server, BIND or another internal server

lego updates any DNS server that accepts RFC 2136 dynamic updates: `dns:dnsupdate`.

- **BIND** (or PowerDNS, Knot): make a TSIG key (`tsig-keygen poldrix-acme`), allow it to update the zone
  (`update-policy { grant poldrix-acme zonesub TXT; };`), then:

  ```bash
  ./poldrix setup --tls dns:dnsupdate \
    --tls-vars DNSUPDATE_NAMESERVER,DNSUPDATE_TSIG_KEY,DNSUPDATE_TSIG_SECRET,DNSUPDATE_TSIG_ALGORITHM \
    --tls-var DNSUPDATE_NAMESERVER=10.0.0.53 --tls-var DNSUPDATE_TSIG_KEY=poldrix-acme \
    --tls-var DNSUPDATE_TSIG_SECRET=… --tls-var DNSUPDATE_TSIG_ALGORITHM=hmac-sha256.
  ```

- **Windows Server DNS** accepts only secure (Kerberos) updates in an Active Directory zone. lego's `dnsupdate` can
  sign with Kerberos (`DNSUPDATE_TSIG_ALGORITHM=gss-tsig` with `DNSUPDATE_TSIG_GSS_REALM`, `_USERNAME`,
  `_PASSWORD`), using a service account allowed to change the zone's TXT records. This is the least tested route;
  delegating a subdomain (below) is often simpler.

**If the zone exists only on your internal DNS**, Let's Encrypt must still see the challenge record, so the zone must
also be resolvable from the internet. Then tell the edge to check the record on **your** server instead of the
public resolvers it asks by default: add `TLS_DNS_RESOLVERS=10.0.0.53:53` to `.env` and rerun `./poldrix setup`.

### 🔧 Your DNS provider has no API, or no wildcard records

**Delegate just the platform's subdomain** to a provider that has both, and keep everything else where it is. In your
current DNS, add NS records for `data.example.com` pointing at, for example, Cloudflare (free plan), deSEC (free) or
Route 53; create the zone `data.example.com` there with the two A records; use that provider's `dns:` mode. Your
domain's other records, mail and registrar don't move.

Without delegation:

- `--tls http` needs no DNS API, but port 80 must be reachable from the internet, it makes one certificate per name,
  and each person's notebook server can't get a name of its own.
- Without wildcard records you'd have to add every name by hand (`auth.`, `catalog.`, `notebooks.`,
  `reports.`, `governance.`, `oauth.`, `s3.`, `storage.`, `seaweed.`, `trino.`, `kafka.` and one per published app),
  and new apps wouldn't be reachable until you add theirs. Delegation is far less work.

### ✅ Your security team issues the certificate: `manual`

Ask for **one certificate for `data.example.com` with `*.data.example.com` as a second name** (a SAN), from a
publicly trusted certificate authority (DigiCert, Sectigo, GlobalSign, …). Put the full chain and the key in
`/etc/poldrix/tls/fullchain.pem` and `privkey.pem` (or `--tls-cert-dir`), then `./poldrix setup --tls manual`.

Renewing: replace both files, then `docker compose -p poldrix restart traefik`. Put the expiry date in your calendar:
nothing renews a manual certificate for you.

### ⛔ A certificate from your company's own (private) CA

Not supported yet. The platform's services call each other by these same names over HTTPS, inside containers that
trust only the public certificate authorities, so a private CA's certificate breaks sign-in between them even when
your users' browsers trust it. Today: a public certificate (`manual` or Let's Encrypt), which can still be for an
internal-only name (section 2).

### ⛔ Another ACME authority (ZeroSSL, Google Trust Services, your own step-ca)

Not supported yet: the edge asks Let's Encrypt. Use `manual` with a certificate from that authority meanwhile.

## 5. Mail

Mail sends invitations, password resets and alerts. Any SMTP server works (`--mail smtp`); the sender
(`--mail-from`, default `noreply@<domain>`) must be one your service may send as, with SPF and DKIM for its domain,
or mail lands in spam. After the install use **Send a test email** on Studio's Status page.

| Service | `--smtp-host` | `--smtp-port` / `--smtp-security` | `--smtp-user` / `--smtp-password` | Note |
|---|---|---|---|---|
| Microsoft 365 | `smtp.office365.com` | `587` / `starttls` | the sending mailbox / its password | SMTP AUTH must be switched on for that mailbox, and Microsoft is retiring password sign-in for it: a connector (below) or a sending service lasts longer |
| Microsoft 365, by connector | your domain's MX host (`<tenant>.mail.protection.outlook.com`) | `25` / `starttls` | none | an inbound connector in Exchange admin that accepts mail from your server's public IP |
| Google Workspace | `smtp-relay.gmail.com` | `587` / `starttls` | as the relay is set: none (by IP) or a user | Admin console › Gmail › Routing › SMTP relay service, allowing your server's IP or requiring sign-in |
| Amazon SES | `email-smtp.<region>.amazonaws.com` | `587` / `starttls` | SES **SMTP credentials** (not your AWS access keys) | verify the domain; leave the sandbox to mail anyone |
| SendGrid | `smtp.sendgrid.net` | `587` / `starttls` | `apikey` / the API key | |
| Mailgun | `smtp.mailgun.org` (EU: `smtp.eu.mailgun.org`) | `587` / `starttls` | the domain's SMTP user / password | |
| Postmark | `smtp.postmarkapp.com` | `587` / `starttls` | the Server API token / the same token | |
| Brevo | `smtp-relay.brevo.com` | `587` / `starttls` | your Brevo login / an SMTP key | |
| Resend | (`--mail resend`) | | `--resend-key` | |
| Your own relay (Exchange receive connector, Postfix) | its address | `25` / `none` or `starttls` | none, if it allows the server's IP | `none` sends unencrypted: only on your own network |

✅ **No mail at all** (`--mail none`): it all works; invitations show a temporary password to whoever invites, and
there are no password-reset mails or alerts.

## 6. Sign-in

People sign in with Poldrix's own accounts (Keycloak), with a second factor of their choice (a passkey or an
authenticator app). Platform admins invite them (Configuration › People).

✅ **Your own directory, by SCIM** (Okta, and others that push by SCIM 2.0: JumpCloud, OneLogin, ...;
[directory.md](directory.md)): the directory pushes people and groups to Poldrix, and people sign in at it
(OpenID Connect). Accounts are made within a minute of the push, before anyone signs in, linked by the directory's own
id; who's disabled or deleted there is disabled here (what they made stays, with a hand-over to-do); groups you bring in
(Configuration › Groups) keep the directory's members. The directory must reach `https://<domain>/scim/v2` for the push. The
first admin stays a local account, for emergencies (`https://<domain>/login?local=1`).

| Step | What |
|---|---|
| 1. Sign-in app | In the directory, an OpenID Connect **web** app: sign-in redirect URI `https://auth.<domain>/realms/poldrix/broker/directory/endpoint`, scopes `openid profile email`. Note the **issuer** (Okta: `https://<you>.okta.com`), **client id** and **secret**. |
| 2. Setup | `./poldrix setup --sign-in scim --oidc-issuer <issuer> --oidc-client-id <id> --oidc-client-secret <secret>`. |
| 3. Token | Studio: Configuration › People › Directory › *Make a SCIM token* (shown once; making a new one later keeps the previous one valid until the directory has the new one). |
| 4. Provisioning | The same app's provisioning (Okta: General › *Enable SCIM provisioning*; Provisioning › Integration): base URL `https://<domain>/scim/v2`, authentication *HTTP Header* with the token, unique identifier `userName`; to the app: create users, update attributes, deactivate users; *Push Groups* for the groups you'll bring in. |
| 5. Roles | Groups named **`Poldrix.Creator`** and **`Poldrix.Admin`**, pushed (other names: `DIRECTORY_CREATOR_GROUPS`, `DIRECTORY_ADMIN_GROUPS` in `.env`); a person's SCIM role of that name counts too. A platform admin also needs `Poldrix.Admin` in the sign-in token's `roles` claim (Okta: Sign On › OpenID Connect ID Token, a *Groups claim* named `roles`, filter *Starts with* `Poldrix.`). |

The SCIM `externalId` must be the person's **subject** in the sign-in token: the account made for them is linked to it
(Okta's user id is both; a push without `externalId` is refused). Nobody is matched by e-mail, and someone the directory
hasn't pushed can't sign in (they're asked to have their administrator assign them). With a directory there is no
*Forgot password?*: a local admin who lost theirs gets a new one in Keycloak's console. Google Workspace provisions by SCIM
only the apps in its own catalogue: until Poldrix is one, connect Google through a directory that pushes (Okta or
JumpCloud with Google as their source), or tell us.

**An installation that already runs with Poldrix's own accounts** can move to your directory: `./poldrix setup --sign-in
scim ...`, then link its accounts to the directory's people **by username** (never by e-mail): `./poldrix link-directory
plan` shows who'd be linked (with both usernames and addresses: a different address is flagged), who stays local, what
to look at (a directory id another account has, a username that only looks the same) and what the directory would then
change, and prints a check
value; `./poldrix link-directory apply <check>` links them. Linked accounts keep everything they own. The first admin
(`POLDRIX_ADMIN_USER`) always stays a local account, whatever the directory has (more: `LINK_KEEP="name1 name2"`). Until then the
directory changes nothing for them (an account the push would make with a username already taken is listed as "not
made"). Moving from a directory back to Poldrix's own accounts isn't supported yet: tell us.

## 7. AI

All AI features are optional; without a model everything else works. A platform admin can add models at any time
(Configuration › AI), and give each feature its own:

| Situation | |
|---|---|
| ✅ Models on your own hardware | **Ollama** on a machine with a GPU (`--ai-url http://10.0.0.12:11434`). The model must support tool calling. [ai-models.md](ai-models.md) has one measured example per model. |
| ✅ An inference server you run | vLLM, LM Studio or anything with an OpenAI-style `/chat/completions` endpoint with tool calling: provider "OpenAI-compatible", its URL. |
| ✅ A cloud model | Anthropic (Claude), OpenAI, Google Gemini (its OpenAI-compatible URL), Mistral, Groq, OpenRouter. Data sent to them follows the private data policy (Configuration › Governance). |

## 8. Before you start: a checklist

- [ ] A server: 4 cores, 16 GB, 60 GB free plus your data (100 GB+ disk recommended); Linux with Docker from Docker's repository.
- [ ] A name you'll keep (it can't change later) and how its two DNS records get made.
- [ ] The certificate route: a `dns:` provider and its credentials, `http` with port 80 open, or a `manual` wildcard certificate.
- [ ] Ports 80 and 443 (and 9093 for outside Kafka clients) from your users to the server; the server's outbound access (section 3).
- [ ] Mail: a service and its SMTP settings, or none.
- [ ] The first admin's user name and email address.
- [ ] Where backups go (`./poldrix backups setup`: a folder, S3, SFTP or a restic server).
- [ ] Optional: an AI model.

Stuck somewhere this page doesn't cover? `./poldrix check` says what it sees; [install.md](install.md#when-a-check-fails)
lists the usual failures.
