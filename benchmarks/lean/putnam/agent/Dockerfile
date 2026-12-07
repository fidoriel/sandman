# Agent image: Lean + Mathlib base, plus Mistral Vibe and the lean-lsp MCP server.
FROM fidoriel/lean-putnam:v4.33.1
USER agent
ENV PATH=/home/agent/.local/bin:/home/agent/.elan/bin:$PATH
RUN curl -LsSf https://astral.sh/uv/install.sh | sh \
 && uv tool install mistral-vibe \
 && uv tool install lean-lsp-mcp \
 && mkdir -p ~/.vibe \
 && vibe mcp add lean-lsp --transport stdio --command lean-lsp-mcp \
      --env LEAN_PROJECT_PATH=/project --tool-timeout-sec 600
# vibe mcp add above wrote the MCP server into ~/.vibe/config.toml; prepend our settings
COPY --chown=agent agent/config.toml /tmp/config.toml
# top-level keys have to come before the [[mcp_servers]] tables
RUN cat /tmp/config.toml ~/.vibe/config.toml > /tmp/merged.toml && mv /tmp/merged.toml ~/.vibe/config.toml && cat ~/.vibe/config.toml
# lean-lsp-mcp watches /project (4100+ directories with Mathlib) with inotify, and CRIU needs about 1 s per
# watch on overlayfs (the checkpoint would take over an hour). Vibe starts the MCP server with only the env
# of its config table, so polling has to be switched on there. [mcp_servers.env] is the last table in the file.
RUN printf 'WATCHFILES_FORCE_POLLING = "1"\nWATCHFILES_POLL_DELAY_MS = "2000"\n' >> ~/.vibe/config.toml \
 && python3 -c "import tomllib,os; c=tomllib.load(open(os.path.expanduser('~/.vibe/config.toml'),'rb')); print(c['mcp_servers'][0]['env'])"
COPY --chown=agent agent/putnam.toml /etc/putnam.toml
COPY --chown=agent agent/entrypoint.sh /usr/local/bin/entrypoint.sh
COPY --chown=agent agent/prompt.md /etc/agent-prompt.md
WORKDIR /project
ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
