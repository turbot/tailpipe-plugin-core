# Threat model

This is what the Tailpipe core plugin protects, where it trusts its input and where it does not, and which control holds each boundary. A change that widens a boundary (the file source reading outside the configured folders, a workflow gaining a secret or a floating reference) is reviewed against this file, and updates it in the same PR.

The plugin is one Go binary. The Tailpipe CLI starts it as a child process, and it provides the `file` source and the custom log table. Parsing formats (grok, regex, delimited, JSON lines) come from the [Tailpipe plugin SDK](https://github.com/turbot/tailpipe-plugin-sdk). The plugin reads files and writes the chunk and collection-state files the CLI asks for, in folders the CLI names over gRPC. The CLI writes the database.

## Assets

| Asset | Why it matters |
|---|---|
| The user's local files, and the Tailpipe database the CLI fills from them | The plugin runs with the user's own rights. Reading a file the user did not point it at, or putting wrong rows in the database, is the harm. |
| The release App private key and the org token (`RELEASE_APP_PRIVATE_KEY`, `SHIPYARD_ORG_TOKEN`, and the Slack and web-builds secrets passed alongside them) | They let a workflow tag, publish and write to this repo. They reach only `.github/workflows/shipyard-release.yml`. |
| The published image on GHCR and the release binaries | Users install the plugin from the registry. A tampered build runs as the user. |

## Boundaries and the control at each

### 1. Partition config, written by the local user

The `paths`, `file_layout` and `patterns` of a partition come from the user's own config files. The config is trusted as much as the user is: the plugin does not defend the user against their own settings. It does keep a sloppy setting from reaching further than it says.

- **Paths** are made absolute (`filepath.Abs` in `FileSource.Init`), and `FileSourceConfig.Validate` requires each to be an existing directory (`utils.IsValidDir`).
- **The walk** uses `filepath.WalkDir`, which does not follow symbolic links to directories. A link to a directory inside a configured folder is listed, not entered, and a configured path that is itself a link to a directory is not entered either (`TestFileSource_DiscoverArtifacts_DoesNotFollowDirectoryLinks`).
- **Layout and patterns** are grok expressions that become Go regular expressions (RE2, linear time, no backtracking), so a bad or hostile pattern cannot hang the plugin.

**Not defended: a link to a file.** A symbolic link to a *file* inside a configured folder is read, because `os.Open` follows it. Making the link needs write access to the folder, not read access to its target, so whoever produces the logs (boundary 2) can make the plugin read any file the user can read and put it in the user's database. Point a source only at folders that no untrusted party can write to. Paths are not checked against an allow list, as the user chose them.

### 2. Log file contents, written by whatever produces the logs

The contents of a log file are untrusted. They may be malformed, huge or crafted.

- **Grok and regex formats** are parsed in the plugin by RE2 regular expressions: linear time, no backtracking, and the content is never executed.
- **Delimited and JSON-lines files** are not parsed by the plugin (SDK v0.11.0): it hands the raw file to the CLI, which reads it with DuckDB. Their content boundary is the CLI's and DuckDB's, not this plugin's.
- **Rows** are written as JSONL chunks for the CLI; the plugin does not write the database.
- **`DownloadArtifact` errors name the file, not its path.** Errors from the directory walk carry the full path to the CLI.

Not defended: the plugin does not cap file size or row count, so disk and memory use follow what the user pointed it at.

### 3. The gRPC channel from the Tailpipe CLI

The CLI starts the plugin and talks to it over gRPC through `hashicorp/go-plugin`, on a local socket (a Unix socket, and loopback TCP on Windows). The plugin's own code makes no network connection and listens on no network port in a normal run. Libraries it links transitively (the AWS SDK and go-getter, through `pipe-fittings`) are not called by any code in this repo.

- **Control:** local-only transport, with a magic-cookie handshake (`TAILPIPE_PLUGIN`) that stops the binary starting as a server when run by hand. There is no further authentication: any process running as the same user can already read what the plugin reads.
- The one exception is the SDK's pprof server, which listens on loopback only when `TAILPIPE_PPROF` is set in the environment. Do not set it on a machine where other users run code.

### 4. Tag and PR events reaching the workflows

Anyone who can open a PR, comment on one, or push a tag reaches a workflow. The workflows hold the release secrets, so these events are the way in.

| Workflow | Event | Control |
|---|---|---|
| `test-pr.yml` | `pull_request` into `develop`, `workflow_dispatch` | Read-only `contents`, no secrets (a fork's PR gets none), `persist-credentials: false`, every action pinned to a commit sha. |
| `test-candidate.yml` | `workflow_dispatch` from the router | Read-only `contents`, no secret and no environment, actions pinned to a commit sha. It publishes nothing. |
| `registry-publish.yml` | push of a `v*` tag | `contents: read` and `packages: write` only, no secret passed (the shared workflow gets the job's own `GITHUB_TOKEN`), and the shared workflow is pinned to a commit of `turbot/steampipe-workflows`, not `@main`. |
| `shipyard-release.yml` | push, tag, PR, review, dispatch | Empty top-level `permissions`; the job gets only what the release needs. A push or dispatch from a bot is refused unless the actor is one of three named bots (`turbot-fleet[bot]`, `turbotio-fleet[bot]` and `github-actions[bot]`), and a bot may not trigger it through another actor. `github-actions[bot]` is any workflow's own token, so this gate keeps out other apps and people's bots, not workflows in this repo. The only workflow that is given the release secrets. |
| `shipyard-pr.yml` | `pull_request_target`, `issue_comment`, `workflow_dispatch` | Empty top-level `permissions`; a comment starts it only on a PR and only when it begins with `/`. |

The two Shipyard workflows are identical in every repo and not edited here. They call shared workflows in `turbot/shipyard-workflows` by the `v0` tag, not by commit, so what they run is reviewed in that repo and changes with its `v0` tag. Moving them to a commit pin is a decision for that repo's owners.

## Out of scope

- A user who points the plugin at files they should not read, or whose own account is compromised.
- The Tailpipe CLI, the database, and other plugins. Their models are in their own repos.
- The plugin SDK's parsing code beyond what is stated above. A flaw there is fixed in the SDK.
- GitHub, GHCR and Go's own supply chain. The module graph is pinned by `go.mod` and `go.sum`; the PR check (`test-pr.yml`) and the release candidate test check the Linux binaries are static and built with the pinned Go (`tools/checkrelease`) before the tag, not the publish itself.

## Keeping this file true

Update this file in the same PR that adds a source or table that reads from somewhere other than a local folder, adds a network listener or a secret, changes a workflow's trigger or permissions, or swaps the regular-expression engine. A reviewer who sees one of those without a change here should ask for it.
