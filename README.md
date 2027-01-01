# Meerkat Fugue

[![CI](https://github.com/lukacf/meerkat-fugue/actions/workflows/ci.yml/badge.svg)](https://github.com/lukacf/meerkat-fugue/actions/workflows/ci.yml)
[![License: MIT OR Apache-2.0](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue)](#license)

Fugue turns issues into reviewed code changes with persistent agent teams.
Connect a GitHub or GitHub Enterprise repository, choose built-in tickets,
Linear or Jira, and let its team plan, implement, test and review the work.

Each repository has its own tracker project, queue, credentials and native
[Meerkat](https://github.com/lukacf/meerkat) mob. Specialists map the codebase,
remember their domains and collaborate with the execution agents. One shared
[Meta console](https://github.com/lukacf/meerkat-meta) exposes the teams,
conversations, memory, work graphs and topology.

![Fugue Home with repository setup and work overview](docs/images/home.jpg)

## Install and start

Install Git, GitHub CLI, Node.js and Rust through [rustup](https://rustup.rs/).
The checkout pins its Rust toolchain. For a source installation:

```sh
git clone https://github.com/lukacf/meerkat-fugue.git
cd meerkat-fugue
cargo install --locked --path .
meerkat-fugue serve --port 8788
```

Open **[http://127.0.0.1:8788/](http://127.0.0.1:8788/)** and choose
**Repositories > Add repository**. Paste its URL, save repository and tracker
access, select a native rkat model account and prepare the team.

Home opens a short animated welcome guide on the first visit. Reopen it with
**Getting started** on Home or in the **Session** menu. It covers connecting
tools, preparing specialists, working an issue and reviewing a pull request.

The [first-repository guide](docs/getting-started.mdx) walks through every step.
For packaged installation, the [bundle guide](scripts/distribution/README.md)
covers all five cooperating Fugue executables, pinned rkat, checksums and upgrades.
Source installations need rkat separately to create and select native model
accounts in setup; existing environment credentials are also supported.

![Fugue getting-started guide showing how to prepare a repository team](docs/images/prepare-team.jpg)

*The built-in guide walks you through connecting tools, preparing a team and reviewing changes.*

## Work with your team

- **Home** brings together attention lanes, retries, active work and setup issues.
- **Board** keeps each repository's tracker lanes and operator actions together.
- **Agents** opens the shared native console, including Memory and Work Graph.
- **Repositories** handles preparation, connections and configuration.

Repository setup maps the code and creates specialists once. Ticket leads,
coders and reviewers then join the same repository mob. Their prompts name the
specialists and require domain consultation. Specialists subscribe to files and
folders; Fugue checks the remote default branch every minute and delivers
matching changes through native admission. Memory, subscriptions and notification
cursors persist across restarts.

Start with a small issue and explicit acceptance criteria. Inspect its workpad,
test evidence and independent review before requesting the final PR gate or
merge. The configured merge procedure rechecks the actual PR head and repository
policy. Missing CI checks are distinct from passed checks. Merging a PR does
not deploy a service unless a deployment procedure is explicitly configured.
See [daily work](docs/daily-work.mdx).

## Configure and host

Browser setup keeps credentials in private application state, outside Git.
`--state-dir /absolute/private/path` chooses that location. AI authentication
belongs to rkat; Fugue stores its native binding references. Browser operator
login and model-provider login are separate.

Advanced installations can run an explicit configuration:

```sh
meerkat-fugue fugue.yaml --port 8788
```

Use [fugue.example.yaml](fugue.example.yaml) for Linear or built-in tickets,
[fugue.jira.example.yaml](fugue.jira.example.yaml) for Jira, and the
[configuration reference](docs/configuration.mdx) for exact options.
[Repository teams](docs/ensemble.mdx) also describes preparing existing local
checkouts and connecting representatives across repositories.

Fugue is for trusted repositories and automation hosts. Agent tools and hooks
execute with the service user's permissions; it is not an OS sandbox. Keep the
listener on loopback or behind an authenticated HTTPS gateway. Every admitted
operator has access to the instance's repositories and controls. Keep deployment
configuration, credentials, databases and transcripts outside this public repo.
See [SECURITY.md](SECURITY.md).

Fugue embeds Meerkat Core and Meta 0.9.43 and bundles the matching rkat CLI.
The [lockfile](Cargo.lock) and [release checksums](scripts/distribution/rkat.json)
pin the runtime and CLI. Each repository is a native mob in the colony. Meta
owns durable identities, session recovery, peer routing and memory. Members
use WorkGraph orders to assign work and record outcomes.

**Upgrading from the custom 0.9.14 build requires separate state.** The stock
runtime cannot read the custom schema 13 or resume outstanding observer work.
Keep the original binary and its complete state together. Use a fresh private
state directory for this build and a separate checkout for testing.
For an existing stock 0.9.40 installation, follow the
[stopped upgrade procedure](docs/operations.mdx#upgrade-and-roll-back).
Check the [storage notes](scripts/distribution/README.md#native-runtime-compatibility)
before opening any old store.

## Documentation

Start at the [documentation home](docs/index.mdx).

- [Your first repository](docs/getting-started.mdx)
- [Daily work](docs/daily-work.mdx)
- [Jira and GitHub Enterprise](docs/jira-and-github-enterprise.mdx)
- [Repository teams](docs/ensemble.mdx)
- [Operations and recovery](docs/operations.mdx)
- [Troubleshooting](docs/troubleshooting.mdx)
- [Architecture](docs/architecture.mdx) and [Status API](docs/status-api.mdx)

## Development

```sh
scripts/repo-cargo fmt --check
scripts/repo-cargo check --all-targets --locked
scripts/repo-cargo test --all-targets --locked
scripts/repo-cargo clippy --all-targets --locked -- -D warnings
```

The normal suite uses local fixtures. Ignored live E2E tests require an explicitly
configured disposable environment. Read [CONTRIBUTING.md](CONTRIBUTING.md),
[AGENTS.md](AGENTS.md) and the [development guide](docs/development.mdx).

## License

Licensed under either [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at your
option. Contributions intentionally submitted for inclusion use those same terms
unless explicitly stated otherwise.

### Organization branding

Deployments can add their organization logo to the shared web navigation by setting both `FUGUE_ORGANIZATION_NAME` and `FUGUE_ORGANIZATION_LOGO_FILE` before starting Fugue. The logo must be a local PNG or WebP file, at most 256 KiB, readable by the Fugue service. It is embedded in the page, so browsers make no external image requests. Without these settings the standard Fugue branding is unchanged. Restart Fugue after changing the image or settings.
