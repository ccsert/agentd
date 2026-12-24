# Reference Non-Root Sandbox Image (`WORKSPACE_MODE_DOCKER`)

This directory provides an Apache-2.0 reference `Dockerfile` for building hardened, non-root runtime containers compatible with `agentd` (`WORKSPACE_MODE_DOCKER`).

## Key Packaging Rules

1. **Install CLIs under `/usr/local/bin` (`0755`), never under `/root` (`0700`)**: `agentd` runs every sandbox container as a non-root `uid:gid` (`sandbox.container_user`, never `0:0`). Binaries symlinked into `/root/...` fail with `EACCES` / `executable file not found` when launched by non-root users.
2. **Keep images credential-free**: Never bake API keys, `.claude/`, `.codex/`, or provider config files into the image. `agentd` dynamically injects per-Run gateway URLs, scoped credentials, Skills, and isolated session stores via `/run/agentd/{cfg,skills,session,tmp}`.
3. **Compatible with `--read-only`**: `agentd` launches sandbox containers with `--read-only`, `--cap-drop ALL`, `--security-opt no-new-privileges:true`, and a private `/tmp` `tmpfs`. Do not rely on writable paths inside `/usr` or `/app`.
4. **Clear `ENTRYPOINT`**: Keep `ENTRYPOINT []` so custom startup wrappers do not interfere with `agentd` lifecycle and probing commands.

## Build

```bash
# Default build (installs claude, codex, and pi)
docker build -t agentd-sandbox:local examples/sandbox-image

# Customize packages or use an internal npm mirror
docker build -t agentd-sandbox:local \
  --build-arg NPM_REGISTRY=https://registry.example.internal/npm \
  --build-arg CLAUDE_PKG=@anthropic-ai/claude-code \
  --build-arg CODEX_PKG=@openai/codex \
  --build-arg PI_PKG=@earendil-works/pi-coding-agent \
  --build-arg OPENCODE_PKG=opencode-ai \
  examples/sandbox-image
```

Teams that need language toolchains (Go, Rust, Java, Python packages, etc.) can build directly on top:

```dockerfile
FROM agentd-sandbox:local
USER root
# Install team-specific build tools under /usr/local
USER 1000:1000
```

## Verify Before Deploying to `agentd`

Confirm that every bundled CLI runs cleanly as non-root under `--read-only` and `--cap-drop ALL`:

```bash
for bin in claude codex pi opencode; do
  docker run --rm --network none --user 1000:1000 \
    --cap-drop ALL --security-opt no-new-privileges:true \
    --entrypoint "" --read-only \
    --tmpfs /tmp:rw,noexec,nosuid,size=64m \
    -e HOME=/tmp -e TMPDIR=/tmp \
    -e XDG_DATA_HOME=/tmp -e XDG_CONFIG_HOME=/tmp \
    -e XDG_CACHE_HOME=/tmp -e XDG_STATE_HOME=/tmp \
    agentd-sandbox:local "$bin" --version || true
done
```

## Example `agentd` Profile Configuration

```yaml
default_workspace_mode: docker
allowed_workspace_roots:
  - /srv/workspaces
  - /srv/shared
sandbox:
  default_image: agentd-sandbox:local
  allowed_images:
    - agentd-sandbox:*
  default_network: bridge
  allowed_networks:
    - bridge
    - none
  allow_host_gateway: true
  container_user: "1000:1000"
  max_sandbox_containers: 16
```
