"""Read-only integration test; never invokes a registry or build."""
import json
import os
from pathlib import Path
import subprocess
import tempfile

import yaml

root = Path.cwd()
workflow = yaml.safe_load((root / ".github/workflows/publish-image.yml").read_text())
# PyYAML safe_load treats YAML 1.1 "on" as boolean True.
trigger = workflow.get("on", workflow.get(True))
assert set(trigger) == {"push"}
push = trigger["push"]
assert push["branches"] == ["main"]
assert push["tags"] == ["v*"]
assert set(push["paths"]) == {"Dockerfile", "audio_cd/**", ".dockerignore", "Dockerfile.dockerignore"}
print("PASS: publication trigger configuration", flush=True)
steps = workflow["jobs"]["build"]["steps"]
meta = next(s for s in steps if s.get("id") == "meta")
gate = next(s for s in steps if s.get("id") == "validated")
login = next(s for s in steps if s.get("uses", "").startswith("docker/login-action@"))
build = next(s for s in steps if s.get("uses", "").startswith("docker/build-push-action@"))
assert steps.index(meta) < steps.index(gate) < steps.index(login) < steps.index(build)
assert build["with"]["tags"] == "${{ steps.validated.outputs.tags }}"
assert gate["env"]["GENERATED_TAGS"] == "${{ steps.meta.outputs.tags }}"
assert "if" not in login and "if" not in build and not gate.get("continue-on-error")
assert meta["uses"] == "docker/metadata-action@v5"

image = "ghcr.io/decibelnet/music-assistant-cd"
for ref, expected in [
    ("refs/heads/main", [image+":2.10.13", image+":latest"]),
    ("refs/tags/v2.10.13-cd-sequential-test1", [image+":v2.10.13-cd-sequential-test1"]),
]:
    with tempfile.TemporaryDirectory() as tmp:
        p = Path(tmp)
        event = p / "event.json"
        event.write_text(json.dumps({"head_commit": {"id": os.environ["GITHUB_SHA"], "timestamp": "2026-01-01T00:00:00Z"}}))
        output = p / "metadata-output"
        output.touch()
        env = dict(os.environ, GITHUB_REF=ref, GITHUB_EVENT_NAME="push",
                   GITHUB_EVENT_PATH=str(event), GITHUB_OUTPUT=str(output),
                   DOCKER_METADATA_SET_OUTPUT_ENV="false")
        for key, value in meta["with"].items():
            env["INPUT_"+key.upper()] = value.replace(
                "${{ github.ref == 'refs/heads/main' }}",
                str(ref == "refs/heads/main").lower())
        env["INPUT_GITHUB-TOKEN"] = os.environ["METADATA_TOKEN"]
        subprocess.run(["node", str(root / "metadata-action/dist/index.js")], env=env, check=True)
        lines = output.read_text().splitlines()
        start = next(i for i, line in enumerate(lines) if line.startswith("tags<<"))
        end = lines.index(lines[start].split("<<", 1)[1], start+1)
        tags = lines[start+1:end]
        assert sorted(tags) == sorted(expected), tags
        for generated, allowed in [(tags, True), (tags+[image+":unexpected"], False)]:
            validated = p / "validated-output"
            validated.write_text("")
            env.update(GENERATED_TAGS="\n".join(generated), GITHUB_OUTPUT=str(validated))
            result = subprocess.run(["python3", "scripts/validate_publication_tags.py"], env=env)
            assert (result.returncode == 0) == allowed
            if allowed:
                assert validated.read_text().splitlines()[1:-1] == expected
            else:
                assert not validated.read_text()
        print("PASS:", ref, expected, flush=True)
