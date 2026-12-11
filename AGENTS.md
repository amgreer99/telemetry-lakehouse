# For AI agents

- Writing notebook or channel code: follow [lake/lakekit/RULES.md](lake/lakekit/RULES.md). These are the same rules marimo's AI panel and the MCP server get.
- Changing the stack: [docs/decisions.md](docs/decisions.md) lists the choices and the rules that follow from them. Keep table-format calls in `lake/lakecore/`.
- Checks: `pytest channels` needs no stack. `marimo check notebooks/marimo/*.py` lints the notebooks. `./lake.sh test` runs everything end to end.
- A new derived channel is a module in `channels/` with tests in `channels/tests/` and a generated model in `pipelines/models/derived/`. Use `lakekit.derive.promote`; do not hand-edit the generated model.
- All data is synthetic, and the passwords are demo values. Do not add real credentials.
