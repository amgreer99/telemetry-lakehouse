"""Point marimo's AI panel at your own OpenAI-compatible model and give it the lakekit rules (docs/howto.md).

    python -m lakekit.agent        writes $XDG_CONFIG_HOME/marimo/marimo.toml (run by the marimo container at start)

Environment (from your shell or a .env file next to docker-compose.yml; nothing is bundled):
    LAKE_AI_BASE_URL   e.g. http://host.docker.internal:11434/v1 (Ollama on your machine), a vLLM or LiteLLM URL, ...
    LAKE_AI_MODEL      the model name that endpoint serves
    LAKE_AI_API_KEY    optional; marimo reads it from the environment at request time, it is never written to disk
    LAKE_AI_MODE       ask (read only) | agent (suggests edits, default) | code_mode (full access)
Without LAKE_AI_BASE_URL only the rules are written; configure a model in marimo's Settings > AI instead.
"""
import json
import os
from pathlib import Path

RULES = Path(__file__).with_name("RULES.md")


def marimo_config(env=os.environ):
    lines = ["[ai]", f"rules = {json.dumps(RULES.read_text())}", f"mode = {json.dumps(env.get('LAKE_AI_MODE') or 'agent')}"]
    base, model = env.get("LAKE_AI_BASE_URL", "").strip(), env.get("LAKE_AI_MODEL", "").strip()
    if base:
        lines += ["", "[ai.open_ai_compatible]", f"base_url = {json.dumps(base)}"]
        if env.get("LAKE_AI_API_KEY"):
            lines.append('api_key = "env:LAKE_AI_API_KEY"')
        if model:
            mid = json.dumps(f"openai_compatible/{model}")
            lines += ["", "[ai.models]", f"chat_model = {mid}", f"edit_model = {mid}", f"custom_models = [{mid}]"]
    # open notebooks run on load, so a walkthrough shows its results (buttons guard anything that writes)
    lines += ["", "[runtime]", "auto_instantiate = true"]
    return "\n".join(lines) + "\n"


def main():
    home = Path(os.environ.get("XDG_CONFIG_HOME") or Path.home() / ".config")
    path = home / "marimo" / "marimo.toml"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(marimo_config())
    base = os.environ.get("LAKE_AI_BASE_URL")
    print(f"lakekit.agent: wrote {path}: rules" + (f", model {os.environ.get('LAKE_AI_MODEL') or '(pick in Settings > AI)'} at {base}"
                                                   if base else "; no LAKE_AI_BASE_URL, so pick a model in Settings > AI"))


if __name__ == "__main__":
    main()
