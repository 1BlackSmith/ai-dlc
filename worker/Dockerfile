ARG NODE_IMAGE=node:22-bookworm-slim
FROM ${NODE_IMAGE}
ARG CLAUDE_VERSION=2.1.358
RUN npm install --global "@anthropic-ai/claude-code@${CLAUDE_VERSION}" \
    && claude --version \
    && npm cache clean --force
COPY entrypoint.sh /usr/local/bin/agent-claude
RUN chmod 0755 /usr/local/bin/agent-claude && mkdir -p /workspace /home/agent
ENV HOME=/home/agent DISABLE_TELEMETRY=1 DISABLE_NONESSENTIAL_MODEL_CALLS=1 CLAUDE_CODE_DISABLE_AUTO_MEMORY=1 DISABLE_AUTOUPDATER=1
WORKDIR /workspace
ENTRYPOINT ["/usr/local/bin/agent-claude"]