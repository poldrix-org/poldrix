# 0001 · Tenancy, and lakehouse names

## Context

A lakehouse's name is the SQL catalog that every query, notebook, pipeline, lake view, shortcut and report uses
(`<lakehouse>.<schema>.<table>`). Trino's catalog names are global to one Trino, and Keycloak, Superset and the
platform's domain also hold names and identities once per installation. So Poldrix had to decide what one
installation serves, and whether lakehouse names need to be unique, renameable or decorated.

## Decision

1. **A tenant is an installation.** One Poldrix stack serves one organization. Everything that holds names or
   identities exists once per stack: one Trino, one Keycloak realm, one Superset, one domain. Two organizations never
   collide, because they never share a stack.
2. **Lakehouse names are unique within the installation and can't be renamed.** A rename would break every query and
   item that names the lakehouse, including code Studio can't see. Collisions only happen inside one organization,
   where a naming convention settles them (`finance_sales`, `emea_sales`). Studio says so when a lakehouse is created.
3. **No automatic suffixes.** Set aside, because each makes every name or query carry something people didn't choose:
   - always suffixing the workspace id (`sales_6db0ae`): no conflicts, but every query carries the suffix and code
     written for other platforms no longer matches;
   - suffixing only when the name is taken: clean names in the common case, uneven otherwise;
   - short names per workspace translated to the full name: easy in Spark (catalog names are per session), but Trino's
     are global, so Studio would rewrite SQL while reports and outside tools still see the full name.
4. **Workspaces and items can be renamed.** They are identified by ids; a renamed workspace keeps its old name as an
   alias for code that uses it.

## Consequences

- A lakehouse name is permanent: choose it with the organization's naming convention in mind
  ([best-practices.md](../best-practices.md)). Shortcuts ([shortcuts.md](../shortcuts.md)) bring data across
  workspaces without new names.
- Serving several organizations means one stack each: the strongest isolation and the simplest model, at the cost of
  each stack's idle memory (see the server sizes in [install.md](../install.md)). Sharing parts of the stack between
  organizations (storage, the catalog, Keycloak realms) while giving each its own Trino, Studio and Superset would be
  cheaper per organization, but isn't built. One stack shared by many organizations is ruled out: the name problem
  returns between organizations, and one mistake would expose every organization's data.
