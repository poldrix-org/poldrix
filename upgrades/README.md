# One-time upgrade steps

`./poldrix upgrade` runs, for the version it upgrades to, every script here that the installation needs, in name
order (so names start with the date). Each takes one argument:

| Argument | Does |
|---|---|
| `needed` | exits 0 when this installation still needs the step (it looks at the installation, not at versions: a step that's done, or never applied, says no) |
| `before` | runs before the new version starts (the old stack may still be running) |
| `after` | runs once the new version is ready |

A failing step stops the upgrade with the command that goes on from there (`./poldrix upgrade --continue …`) or
back (`./poldrix upgrade --rollback`). Database migrations of the stack's own parts (Studio, Keycloak's realm,
Superset, Lakekeeper, OpenFGA, OpenMetadata) need no step: each runs its own at every start.

## The steps

| Step | Since | Does | Check |
|---|---|---|---|
| `2027-01-compressed-swap.sh` | 2027.01.1 | adds compressed swap in memory (`scripts/install-zram.sh`) to a server set up before 2027.01.0. A server that can't have it (a container, a kernel without zram) is told so and the upgrade goes on; one where it was taken out with `--remove` stays without | `./poldrix check` says "compressed swap in memory" |

A step a later release needs is added here, with what it does and how to check it went well.
