# People and groups from your directory

By default Poldrix keeps its own accounts: platform admins and workspace admins invite people
([onboarding.md](onboarding.md)). An organisation whose people and groups live in a directory (Okta, JumpCloud,
OneLogin, or any OpenID Connect directory that pushes by SCIM 2.0) can connect it instead: the directory then decides
who has an account, who is a creator or a platform admin, and who is in the groups that workspace roles, domain roles
and row rules name.

- Setting it up, step by step: [install-your-way.md](install-your-way.md#6-sign-in).
- What changes for people (registration, invitations, second factor, emergencies): [onboarding.md](onboarding.md).
- The security rules behind it: [security.md](security.md#the-directory-and-the-accounts).

## Sources

Where people come from is one setting, `DIRECTORY_SOURCE` (`./poldrix setup --sign-in ...` writes it):

| Source | People and groups | Sign-in |
|---|---|---|
| `builtin` (the default) | Poldrix's own accounts and invitations; groups kept in Studio | Keycloak's own form, with Poldrix's second factor |
| `scim` | any directory that pushes by SCIM 2.0 to `https://<domain>/scim/v2` | at the directory's OpenID Connect provider (identity provider `directory`), then Poldrix's own second factor |
| `sim` | the test directory, for development and automated tests only (below) | at the test directory, then Poldrix's own second factor |

One source at a time. Moving an installation that already runs on its own accounts onto a `scim` directory is supported
(`./poldrix link-directory`, below); moving from a directory back isn't supported yet.

## How it works

Every source fills one copy in Studio's database: people (the directory's id, username, e-mail, name, enabled, member
or guest), groups, memberships and role assignments. Nothing else in Studio reads a directory directly. One engine
applies the copy after every change and every minute:

- **Accounts**: each person's Keycloak account is found by the directory's immutable id (the user attribute
  `dir_id`, from the SCIM `externalId`), never by e-mail or username. Accounts are made when the directory pushes the
  person, within a minute and before they ever sign in, and linked to their subject at the provider. Someone the
  directory hasn't pushed is refused at the sign-in.
- **Creators and platform admins**: groups (or a person's SCIM roles) named `Poldrix.Creator` and `Poldrix.Admin`
  (other names: `DIRECTORY_CREATOR_GROUPS`, `DIRECTORY_ADMIN_GROUPS`). Creators change within a minute. The admin role
  is applied by Keycloak at sign-in: when it's given or taken away, Studio signs the person out everywhere, so their
  next sign-in applies it.
- **Groups brought in**: a platform admin, or a domain's owners for their domain, brings a directory group into Poldrix
  (Configuration › Groups, *Bring in a directory group*; MCP `bring_in_group`). It becomes a Poldrix group whose
  members follow the directory; nobody changes them in Studio. Row and column rules, workspace roles and domain roles
  use it like any group. A group made in Studio can be switched to follow a directory group (`adopt_directory_group`),
  after someone else approves the plan of who would join and leave.
- **Workspace roles from groups**: a workspace admin gives a group a role (Settings › Members › Groups; MCP
  `set_group_role`). Each member gets the role, recorded as given by the group; leaving the group takes it away. A role
  someone gave by hand stays.
- **Domain owners and stewards from groups**: a domain's page can name a group as its owners or stewards (MCP
  `set_domain_group`), with the same bookkeeping. A domain that loses its last owner this way becomes a to-do for the
  platform admins rather than being left without one.
- **Leavers**: someone disabled or deleted in the directory is disabled here, the way an admin disables someone: signed
  out everywhere, tokens revoked, scheduled runs paused with the reason, and a to-do to hand over what they own.
  Nothing is deleted because the directory says so. Enabled again there, enabled again here.
- **A directory round that fails** changes nothing: the last copy stays, and a platform alert goes out after ten
  minutes.
- **Local emergency admins**: the first admin (and any other local platform admin) stays a Poldrix account, out of
  every directory's reach, signing in at `https://<domain>/login?local=1` with a password and second factor. Each such
  sign-in while a directory is connected is in the audit log and mailed to the platform admins.

Configuration › People › **Directory** shows the source, the last round and what it found, accounts that couldn't be
made (an id on two accounts, a username already taken), the groups brought in and the to-dos (MCP `directory_status`).

## The SCIM endpoint

`https://<domain>/scim/v2` (RFC 7643 and 7644) answers only when `DIRECTORY_SOURCE` is `scim` (or `sim`):

- **Resources**: `Users`, `Groups`, `ServiceProviderConfig`, `Schemas`, `ResourceTypes`. GET with the filters
  `userName eq`, `externalId eq`, `displayName eq` and `id eq`; POST, PUT, PATCH (add, replace and remove, with and
  without paths) and DELETE.
- **DELETE** of a person disables them (never deletes); of a group, removes it from the copy.
- **A person's `externalId`** must be their subject in the provider's sign-in token, and can't change once set: a PUT
  or PATCH that changes it is refused (400, `mutability`). To change it, the directory deletes the person and creates
  them anew. A push without `externalId` is refused.
- **The token** is made by a platform admin in Configuration › People › Directory (MCP `scim_token`): shown once, kept
  as a hash. Making a new one keeps the previous one valid until the directory has switched over.
- Requests are limited in size (1 MB) and rate (1,200 a minute) and audited.
- Google Workspace provisions by SCIM only the apps in its own catalogue: connect Google through a directory that
  pushes (Okta or JumpCloud with Google as their source).

## Moving an existing installation onto a directory

`./poldrix setup --sign-in scim ...`, then `./poldrix link-directory plan` links the existing accounts to the
directory's people **by username** (never by e-mail). The plan shows who would be linked (both usernames and addresses:
a different address is flagged), who stays local, what to look at (an id another account has, a username that only
looks the same) and what the directory would then change, and prints a check value; `./poldrix link-directory apply
<check>` links them. Linked accounts keep everything they own. The first admin always stays local (more:
`LINK_KEEP="name1 name2"`). Platform admins can also link guests and creators from Studio (MCP
`link_directory_accounts`).

## The test directory (`sim`)

A small directory of Poldrix's own (`images/directory-sim`) for development and automated tests: people, groups and
role assignments defined on a page or through its API, pushed to Studio by SCIM, with an OpenID Connect sign-in. It
lets tests show directory changes taking effect without a real directory.

It is **never for a real installation**: whoever holds its admin token decides who signs in. Both the service and
Studio's `sim` setting refuse to start unless the installation is marked a test site (`POLDRIX_TEST_SITE=1`, set by
`./poldrix setup --test-site`); it runs only under the compose profile `test-directory`, at `directory.<domain>`, with
its admin page behind the platform admins' sign-in, and says "Test directory" on every page.

## Limits

- Pipelines run as their workspace's identity, not as external directory service principals.
- Excel's *Organizational account* sign-in to the OData feed isn't supported: use a personal access token
  ([excel.md](excel.md)).
