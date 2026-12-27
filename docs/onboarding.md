# Onboarding: accounts, invitations and workspaces

How people get onto Poldrix and start working.

## Rules

| Topic | Rule |
|---|---|
| Registration | **Invite-only.** No public sign-up page. |
| Who invites | **Workspace admins** invite into their workspace (Settings → Members); **platform admins** (`poldrix-admins`) invite anyone, with or without a workspace. |
| Account kinds | **Guest**: invited by a workspace admin, works in the workspaces they're added to, can't create workspaces. **Creator**: invited by a platform admin, or a guest promoted by one; creates workspaces within the quota. **Platform admin**: `poldrix-admins`. |
| Governance roles | **Domain owners** (named by platform admins) and **domain stewards** (named by owners) look after the metadata of their domain's tables without being members of its workspaces; they don't see the data ([governance.md](governance.md)). |
| Quotas | Creators: 3 workspaces each (admins can raise it per person); storage cap per workspace; one notebook server per person (2 GB, 4 CPUs); pipeline runs queued platform-wide (max 3 at once, 3.5 GB each). |
| Email | Any SMTP server (`SMTP_*` in `.env`; Keycloak and Studio use the same). With Resend, `RESEND_API_KEY` alone is enough ([install.md](install.md#mail)). |
| Sign-in | Password policy (12+ chars, not the username or email, not one of the last 3), brute-force lockout, self-service password reset (not while a directory is connected), **2FA for everyone**: at the first sign-in each person chooses a passkey or an authenticator app. |
| Directory | The platform is single-tenant, so everybody signed in sees who else is on it (names and e-mail addresses). Fields that name people pick them from a list as you type: owners, stewards, a domain's people, a product's owner and a group's members only from the platform's people; adding a workspace member also takes a new person's address (they're invited as a guest); e-mail recipients (alerts, subscriptions, quality checks, pipeline e-mails) only the workspace's members. The list leaves out service accounts, the automated test accounts (`poldrix-test`), disabled and deleted accounts, and addresses at the reserved test domains (`.invalid`, `.test`, `.example`, `.localhost`), and marks people invited who haven't signed in yet. |
| Account page | Studio **Account** (menu under your name): profile, account kind, quota and workspaces; appearance (light / dark / system, saved per person); personal access tokens; links to Keycloak's account console for password, 2FA / passkeys and active sessions. |
| First sign-in | **Choose a second factor** (Studio: a passkey or an authenticator app, set up on Keycloak's own page), then the **Welcome page**: *Create a workspace*, optionally from one of the four tutorials as a template; people invited into a workspace land there. |

## With a directory (SCIM 2.0 / OpenID Connect)

When the platform's people come from a directory (setup: [install-your-way.md](install-your-way.md#6-sign-in); how it
works: [directory.md](directory.md)) the rules above change like this:

| Topic | With a directory that pushes (SCIM: Okta, JumpCloud, OneLogin, ...; the test directory) |
|---|---|
| Registration | The directory pushes people: their account is made **within a minute**, before they ever sign in, linked to them by the directory's id. Someone it hasn't pushed is refused at the sign-in. |
| Invitations | None: adding someone to a workspace takes people who have an account; a group's role covers those who haven't yet. |
| Account kinds | **Guest** unless the directory gives them the role `Poldrix.Creator` / `Poldrix.Admin`, or puts them in a group of that name (`Poldrix.Creator`, `Poldrix.Admin`; other names: `DIRECTORY_CREATOR_GROUPS`, `DIRECTORY_ADMIN_GROUPS`). An admin role arrives at their next sign-in (the provider's token carries it in its `roles` claim). |
| Leaving | Disabled or deleted in the directory: disabled here within a minute (signed out, tokens revoked, schedules paused, a hand-over to-do for the platform admins); enabled again there, enabled again here. Nothing they own is deleted. |
| Second factor | Poldrix's own, after the directory's sign-in, as for Poldrix's own accounts. |
| Groups | A platform admin (or a domain's owners) brings in a directory group (Configuration › Groups, *Bring in a directory group*): its members follow the directory. A workspace admin gives a group a role (Settings › Members › Groups); a domain's page names a group as its owners or stewards (*Add a group*). |
| Emergencies | The local accounts (the first admin) sign in at `/login?local=1`, with password and second factor; each such sign-in is in the audit log and mailed to the platform admins. No directory ever changes them. |

## Sessions and 2FA

2FA is proven once per device and session, not on every sign-in (as at Microsoft, Google, GitHub). One session length
for everyone (no "Keep me signed in" box):

| | Ends after |
|---|---|
| Not used | 7 days (`POLDRIX_SESSION_IDLE_DAYS` in `.env`, 1-30) |
| In any case | 30 days |

* 2FA again on a new device or browser, after the session ends, after "sign out everywhere"
  (Account → Devices and sessions) or when an admin disables the account.
* **Step-up**: the admin pages need a sign-in (password + 2FA or a passkey) within the last 24 hours
  in that browser: Studio checks the token's `auth_time` and sends people back to Keycloak with
  `max_age=86400`. The Keycloak admin console does the same with levels of authentication (its own
  flow `browser-admin`: the browser's session counts only while its password and its 2FA are less
  than 24 hours old; the console asks for level `2fa`), and its sessions last 24 hours.
* **Passkeys** (Touch ID, Windows Hello, phone, security key) or an **authenticator app**: each person chooses at
  the first sign-in, and can add the other later under Account → Password and 2FA. There is no passwordless sign-in.
* **Recovery codes**: right after the passkey or authenticator app, Studio offers twelve one-time codes (Keycloak's
  `CONFIGURE_RECOVERY_AUTHN_CODES`; "Not now" skips it; new ones later under Account → Password and 2FA). At the
  sign-in, *Try another way* → a code instead of the second factor, in every flow (Studio's, the other apps', the admin
  console's). They don't count as a second factor on their own: whoever has only codes is asked to choose one.
* **A lost second factor** without codes: a platform admin resets it (Configuration › People → the person's ⋯ → *Reset 2FA*, MCP
  `reset_second_factor`; a platform admin's own on the server, `./poldrix reset-2fa`: Studio's Keycloak account may never
  change admins). Passkeys, apps and codes go, the person is signed out, the password stays; at the next sign-in Studio
  asks for a new one. In the audit log. See [operate.md](operate.md#people-and-admins).
* **Until a person has a second factor**, Studio shows only the page where they choose one; the other apps
  (notebooks, reports, governance) refuse the sign-in and point at Studio, also in a browser that is signed in to
  Studio already. The same for people from a directory (`scim`, the test directory): after the
  directory's sign-in, Poldrix's own second factor.
* A passkey belongs to the address it was made on: after a change of the platform's address, people make a new one
  (an admin deletes the old one in Keycloak; without another second factor left, Studio asks them to choose again).
* Studio's cookie lasts 30 days; Studio's session still ends when Keycloak's does.
* Invitations to reserved names (`.invalid`, `.test`, `example.com`, ...) never send email (they'd
  bounce and hurt the sending domain): the inviter gets the temporary password instead.

## The journey

1. **Invite.** A workspace admin enters `ada@example.com` and a role. Studio creates the Keycloak
   account (group `poldrix-guests`, email unverified, required actions: set password,
   verify email) and Keycloak sends the invitation link. The role is applied at the first
   sign-in; until then the invitation is listed under Settings → Members → *Invitations* (and as
   *invited, not set up yet* on the admin page), where **Revoke** takes it back: the invitation
   goes, and so does the account it made while it was never set up (a mistyped address, say).
   If the email already has an account, it's simply added (no new account, no email).
2. **Accept.** The link opens Keycloak: set a password; then Studio asks them to choose a passkey or an
   authenticator app, and they're in, inside the workspace they were invited to.
3. **Grow.** A platform admin can promote a guest to creator (admin page), or invite creators
   directly. Creators see *New workspace* and the templates.
4. **Leave.** Disabling an account (admin page) signs the person out everywhere, revokes their
   personal access tokens and removes them from workspaces they don't own. Nobody can remove or
   demote themselves, so a workspace always keeps an admin; a disabled sole admin leaves the
   workspace to platform admins.

## Moving parts

- **Keycloak** (realm `poldrix`): groups `poldrix-guests`, `poldrix-creators`, `poldrix-admins`;
  `registrationAllowed` stays off; password policy `length(12) and notUsername and notEmail and
  passwordHistory(3)`; brute-force lockout (10 failures, up to 15 min); the second factor
  of each person's choice (Studio's `/second-factor` page starts Keycloak's `webauthn-register` or `CONFIGURE_TOTP`;
  the other apps' clients sign in through the flow `browser-apps`, which refuses who has none yet, on its forms and for a
  browser signed in already alike); the automated
  test accounts (group `poldrix-test`, role `poldrix-2fa-exempt`) are exempt.
- **Email**: `poldrix-init` (`deploy/init.sh`) configures Keycloak's SMTP and password reset from
  `RESEND_API_KEY` or `SMTP_*`. Studio emails invitations through Keycloak's execute-actions email,
  which returns to `https://<domain>/` (an allowed redirect of the `studio` client). Without a mail
  server the inviter gets a one-time temporary password instead.
- **Invitations** need to create users, which Studio's Keycloak account (`studio-kc`) otherwise
  can't (it may only register clients). Keycloak's fine-grained admin permissions (v2) give
  `studio-kc` user management **only for members of `poldrix-guests` and `poldrix-creators`**, never
  for `poldrix-admins` or service accounts (it can't read or reset an admin), plus "execute actions
  email" for the invitation. Tested by `tests/invite_flow.py`.
- **Groups for row and column security** (Configuration › Groups: "Sales managers", "Finance") are Keycloak groups under
  `/poldrix-groups`. `studio-kc` may make, rename and delete groups there and put guests and creators in them; every
  other group (`poldrix-admins`, `poldrix-test`, …) is closed to it by a permission of its own, written by
  `poldrix-init` at each deploy (a group made outside Studio later is closed at the next deploy). Platform admins are
  put in such groups in Keycloak's admin console. Names starting with `poldrix` are refused: the claim below carries
  group names without their path. How rules use them: [security.md](security.md#row-and-column-security).
- **Account kinds** come from the token's `groups` claim.
- **A new workspace's domain and second admin** (both optional): the domain's owners confirm it ([governance.md](governance.md)); the
  second admin is someone who already uses the platform. When either fails, the workspace is there all the same and Studio says what's left.
- **Workspace creation**: Studio checks *creator* + quota (`quotas` table, admin page), creates the
  Lakekeeper project as `poldrix-ops` and makes the creator its admin. People can't create
  Lakekeeper projects with their own token, so nobody bypasses Studio.
- **Storage quota**: Studio measures a workspace's lakehouse storage (object storage under
  `ws/<id>/`) and refuses uploads, loads and copy steps over the cap; the admin page shows usage.
  Notebooks write to storage directly with vended credentials, so the cap doesn't bind them; a hard
  cap would need one SeaweedFS bucket per workspace (bucket quotas).
- **Templates**: the four tutorial workspaces, exported as bundles (`studio/app/workspace_templates`);
  *Create from template* (on `/welcome` and New workspace) imports one into a new workspace, with
  lakehouses renamed with a suffix, and offers to run its pipeline.
- **Configuration › People** (platform admins): people (kind, last sign-in, workspaces), invite,
  promote/demote, resend or revoke an invitation, disable; quotas and usage.
