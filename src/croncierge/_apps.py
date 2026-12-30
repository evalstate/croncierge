"""Pages that a host draws in the conversation. Each is one file that loads nothing else,
so it works offline and under the strict rules hosts set for apps."""

from collections.abc import Sequence
from pathlib import Path

MIME_TYPE = "text/html;profile=mcp-app"
SHARED = Path(__file__).parent / "apps"


def build_page(title: str, files: Sequence[Path]) -> str:
    """Join an app's HTML, styles, and script with the ones every app shares."""

    def read(kind: str) -> str:
        found = [SHARED / f"shared{kind}", *(f for f in files if f.suffix == kind)]
        return "\n".join(f.read_text("utf-8") for f in found if f.exists())

    return f"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{title}</title>
<style>
{read(".css")}</style>
</head>
<body>
{read(".html")}<script type="module">
{read(".js")}</script>
</body>
</html>
"""
