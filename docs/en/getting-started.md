# Getting started with agentd

Install the daemon, check your environment, and run a coding agent in an isolated Git worktree. This walkthrough uses Codex. Install the Codex CLI and set up its authentication before starting, or use another installed runtime shown by `agentd runtime list --level local`.

## 1. Install agentd

Download the archive for your OS and architecture from [GitHub Releases](https://github.com/ccsert/agentd/releases). Builds cover macOS and Linux on arm64 and amd64, plus Windows on amd64. Download `checksums.txt` and check the selected archive's SHA-256 before extracting it. On macOS use `shasum -a 256 <archive>`, on Linux use `sha256sum <archive>`, and on Windows use `Get-FileHash <archive> -Algorithm SHA256`. Put `agentd` (or `agentd.exe`) on your `PATH`.

To build from source, use the Go toolchain pinned in [go.mod](../../go.mod).

```bash
make build
./bin/agentd version
```

This produces `bin/agentd`, the official `bin/agentd-hook-secret-vault` plugin, and `bin/minimal-control-plane`. The daemon and CLI share one binary built with `CGO_ENABLED=0`.

## 2. Configure a Profile and start the daemon

The default Profile is `default`. Run `agentd init --mode local` to scaffold a local configuration, or create `~/.agentd/profiles/default/config.yaml` with an absolute path to the projects this Profile can open.

```yaml
listen_addr: auto
local_auth: true
allowed_workspace_roots:
  - /absolute/path/to/your-projects
```

`auto` uses a Unix domain socket on macOS and Linux and a named pipe on Windows. To use the TypeScript or Java TCP examples, set the listener to `127.0.0.1:17420`. The daemon creates a high-entropy bearer token in the Profile's `daemon.token` file, which the CLI reads automatically.

```bash
agentd daemon run --local
```

Leave this running in the first terminal. Use `agentd daemon status` to inspect it from another terminal. Each Profile data directory has one active daemon. See [system services](operations.md#system-services-and-logs) for launchd, systemd, and Windows Service.

## 3. Check the environment

In a second terminal, inspect Profile paths, daemon connectivity, tools, plugins, and native runtimes.

```bash
agentd doctor
agentd diag
agentd runtime list --level local
agentd runtime list --level account
agentd runtime list --level models
agentd runtime inventory codex --workdir "$PWD"
```

The local probe discovers binaries and capabilities. The account probe can contact the provider. ACP-compatible executables can be registered with a [YAML manifest](../../examples/runtimes.d/README.md) in `~/.agentd/runtimes.d/`.

## 4. Run an agent

Change to a Git repository under an allowed workspace root. The following command uses a separate local worktree and closes the session when the initial turn finishes.

```bash
agentd run --runtime codex --local-worktree --workdir "$PWD" \
  --close-after-turn "Summarize the repository's modules and entry points."
```

Copy the printed Run ID to a shell variable called `run_id`. Replay the persisted records and inspect the workspace.

```bash
agentd watch "$run_id" --follow=false
agentd diff "$run_id" --patch
```

For a multi-turn terminal session, use:

```bash
agentd chat --runtime codex --workdir "$PWD"
```

Enter `/help` to see the chat commands. `/quit` or `/exit` closes the session and ends the Run. Use `/detach` to leave the Run active and follow it again with `agentd watch <run_id>`. Start chat with `--keep-alive` to preserve the Run on quit or end of input.

Try `agentd --lang zh --help` or `agentd --lang en --help`. Set `AGENTD_LANG=en` to prefer English across commands, or use `--lang auto` to follow the system locale. Terminal colors use `--color auto|always|never`. `NO_COLOR=1` disables ANSI and `CLICOLOR_FORCE=1` requests it for an eligible terminal.

On an active Run, `agentd steer "$run_id" --mode after_turn "Focus on internal/"` schedules another turn. `agentd compact "$run_id" --instructions "Keep the conclusions"` requests native context compaction where supported. `agentd abort "$run_id"` aborts the current turn and `agentd cancel "$run_id" --complete-if-idle` closes an idle Run successfully.

## 5. Worktrees, Docker, providers, and integrations

### Parallel worktrees and Shadow Git

Use `--worktree-cleanup on_success --close-after-turn` when the daemon should remove the managed worktree following successful closure. Keep the default `keep` while you intend to inspect files or merge parallel results. `agentd merge-check "$run_a" "$run_b"` previews a three-way merge. For an ordinary directory without Git metadata, pass `--local-worktree --shadow-git` to build the Git baseline outside the original directory.

### Docker in-container sandboxes

```bash
agentd run --runtime codex --docker-image my-registry/agentd-runtime-codex:latest \
  --docker-network bridge "Run the available local tests and summarize failures."
```

`WORKSPACE_MODE_DOCKER` executes adapted Runtime CLIs (`codex`, `claude`, `dsh-native`, `pi`, `acp`) directly inside a hardened non-root container with bind-mounted workspace and isolated session storage. Networking defaults to the Profile `sandbox.default_network` (`bridge` by default) and can be set to a custom Docker network or `none`. See [container-isolated execution](sandbox-execution.md) and [operations and hardening](operations.md).

### Per-Run model provider, Skill, and MCP server

Using `--provider-api-key-secret` requires the [Secret Vault hook](../../cmd/agentd-hook-secret-vault/README.md) to be enabled for the running daemon. Authorize the selected runtime when storing the alias.

Set the key in `MY_GATEWAY_KEY` in your shell before running the command. You can also replace `--provider-api-key-env MY_GATEWAY_KEY` with `--provider-api-key-secret my-gateway` to use a Profile Vault alias. The two key sources are mutually exclusive. The driver projects provider settings and credentials onto the session without rewriting the host's existing sign-in.

```bash
agentd run --runtime codex --workdir "$PWD" \
  --model my-model --provider-id custom \
  --provider-base-url https://gateway.example.com/v1 \
  --provider-wire-api openai_responses --provider-api-key-env MY_GATEWAY_KEY \
  --skill ./skills/review --mcp 'docs=https://mcp.example.com/docs' \
  --close-after-turn "Review the current changes using the review Skill."
```

### Control planes and SDKs

For a local reference control plane, run `bin/minimal-control-plane`, then start the daemon with `AGENTD_CONTROL_PLANE_ENDPOINT=http://127.0.0.1:17430 bin/agentd daemon run`. The [reference implementation](../../examples/minimal-control-plane/README.md) includes a full walkthrough. For inventory-only nodes, enroll a separate Profile with `agentd connect <url> --profile inventory --heartbeat-only --enroll-token "<once>"`. For desktop apps, see [`sdk/go/local`](../../sdk/go/local/README.md); for Go polling control planes, see [`sdk/go/cpkit`](../../sdk/go/cpkit/README.md). The [SDK guide](sdk-guide.md) covers Go, TypeScript, and Java clients.

## Further reading

- [CLI commands and flags](cli-reference.md)
- [Profile configuration](configuration.md)
- [Operations and hardening](operations.md)
- [Architecture](architecture.md) · [Protocol](protocol-v1.md) · [Host interaction recovery](host-interactions.md) · [Runtime model discovery](model-catalog.md)
- [Runtime driver specification](driver-spec.md) · [Runtime compatibility matrix](runtime-compatibility.md) (12 built-in families / 20 built-in IDs)
