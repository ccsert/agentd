# Reference non-root sandbox runtime image for agentd (WORKSPACE_MODE_DOCKER).
#
# Design invariants enforced by this template:
#   1. All runtime CLIs live under /usr/local/bin (0755, world-executable) and
#      NEVER under /root (0700), so arbitrary non-root UID:GID users can run them.
#   2. No credentials, tokens, or provider config files are baked into the image;
#      agentd injects per-Run gateway settings, skills, and isolated session stores
#      under /run/agentd/{cfg,skills,session,tmp} at runtime.
#   3. ENTRYPOINT is cleared so agentd's hardened container lifecycle works cleanly
#      with --read-only, --cap-drop ALL, and --security-opt no-new-privileges:true.
#
# Build example:
#   docker build -t agentd-sandbox:local examples/sandbox-image
#
# Build with pinned CLI packages / internal npm registry:
#   docker build -t agentd-sandbox:local \
#     --build-arg NPM_REGISTRY=https://registry.npmjs.org \
#     --build-arg CLAUDE_PKG=@anthropic-ai/claude-code \
#     --build-arg CODEX_PKG=@openai/codex \
#     --build-arg PI_PKG=@earendil-works/pi-coding-agent \
#     --build-arg OPENCODE_PKG=opencode-ai \
#     examples/sandbox-image

FROM node:22-bookworm-slim

ARG SANDBOX_UID=1000
ARG SANDBOX_GID=1000
ARG NPM_REGISTRY=""
ARG CLAUDE_PKG="@anthropic-ai/claude-code"
ARG CODEX_PKG="@openai/codex"
ARG PI_PKG="@earendil-works/pi-coding-agent"
ARG OPENCODE_PKG=""

ENV DEBIAN_FRONTEND=noninteractive \
    NPM_CONFIG_PREFIX=/usr/local \
    NPM_CONFIG_CACHE=/tmp/.npm-build-cache \
    PATH="/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"

RUN apt-get update && apt-get install -y --no-install-recommends \
      bash \
      ca-certificates \
      curl \
      git \
      jq \
      openssh-client \
      python3 \
      ripgrep \
    && rm -rf /var/lib/apt/lists/*

# Ensure the non-root UID:GID exists cleanly (reuse existing node:1000 if matching).
RUN if ! getent group "${SANDBOX_GID}" >/dev/null; then \
      groupadd -g "${SANDBOX_GID}" sandbox; \
    fi \
 && if ! getent passwd "${SANDBOX_UID}" >/dev/null; then \
      useradd -m -u "${SANDBOX_UID}" -g "${SANDBOX_GID}" -s /bin/bash sandbox; \
    fi

# Install requested runtime CLIs globally under /usr/local (never /root) so any
# non-root container_user configured by agentd can execute them under --read-only.
RUN set -eu; \
    if [ -n "${NPM_REGISTRY}" ]; then \
      npm config set registry "${NPM_REGISTRY}"; \
    fi; \
    pkgs=""; \
    for pkg in "${CLAUDE_PKG}" "${CODEX_PKG}" "${PI_PKG}" "${OPENCODE_PKG}"; do \
      if [ -n "${pkg}" ]; then \
        pkgs="${pkgs} ${pkg}"; \
      fi; \
    done; \
    if [ -n "${pkgs}" ]; then \
      npm install -g --no-audit --no-fund ${pkgs}; \
    fi; \
    chmod -R a+rX /usr/local/lib/node_modules /usr/local/bin; \
    rm -rf /tmp/.npm-build-cache /root/.npm

# Pre-create standard mount points so read-only containers never fail bind mounts.
RUN mkdir -p /workspace /shared /run/agentd/cfg /run/agentd/skills /run/agentd/session /run/agentd/tmp /run/agentd/certs \
 && chmod 0755 /workspace /shared /run/agentd /run/agentd/cfg /run/agentd/skills /run/agentd/session /run/agentd/tmp /run/agentd/certs

WORKDIR /workspace
ENTRYPOINT []
USER ${SANDBOX_UID}:${SANDBOX_GID}
CMD ["sleep", "infinity"]
