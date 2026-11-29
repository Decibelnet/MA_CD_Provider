"""Fail closed on unexpected publication tags."""
import os
import re

IMAGE = "ghcr.io/decibelnet/music-assistant-cd"

def validate(event, ref, generated):
    if event != "push":
        raise ValueError("Unsupported event")
    if ref == "refs/heads/main":
        expected = [f"{IMAGE}:2.10.13", f"{IMAGE}:latest"]
    elif re.fullmatch(r"refs/tags/v[A-Za-z0-9_.-]{0,127}", ref):
        expected = [f"{IMAGE}:{ref.removeprefix('refs/tags/')}"]
    else:
        raise ValueError("Unsupported reference")
    actual = generated.splitlines()
    if sorted(actual) != sorted(expected):
        raise ValueError("Generated tags do not exactly match allowed tags")
    return expected

if __name__ == "__main__":
    tags = validate(os.environ["GITHUB_EVENT_NAME"], os.environ["GITHUB_REF"],
                    os.environ["GENERATED_TAGS"])
    with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as output:
        output.write("tags<<VALIDATED_TAGS\n" + "\n".join(tags) + "\nVALIDATED_TAGS\n")
