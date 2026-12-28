"""What a person sees when they start a server in a terminal."""

from importlib.metadata import version

from rich.align import Align
from rich.console import Console, Group
from rich.table import Table
from rich.text import Text

DOCS = "https://croncierge.mintlify.site"

BELL = """\
                  ⢀⢀⢀⢄⢄⢄⢄⢀⢀⢀
            ⢀⢀⢔⠔⠕⠑⠁⠁⠁⠁⠁⠁⠁⠁⠁⠑⠑⠑⠔⢄⢄
         ⢀⢔⠔⠑⠁ ⣀⣠⣤⣶⠶⠶⠾⠿⠿⠷⠶⠶⣶⣤⣄⣀ ⠁⠑⠕⢄⢀
       ⢀⠔⠑⠁⢀⣠⡶⠟⠛⠉ ⢀⣀⣀⣠⣤⣤⣄⣀⣀⡀ ⠉⠛⠻⢶⣄⡀ ⠑⢕⢄
     ⢀⠔⠁ ⣠⣶⠟⠉ ⣀⣤⡶⠟⠛⠋⠉⠉⠉⠉⠉⠉⠙⠛⠻⢶⣤⣀ ⠉⠻⣶⣄ ⠑⢕⢄
   ⢀⢔⠅ ⢠⣾⠋⠁⢀⣴⠿⠋⠁    ▗▖▐▌▗▖    ⠈⠙⠿⣦⡀⠈⠙⣷⡄ ⠑⢅
  ⢀⢔⠁ ⣴⡟⠁⢀⣴⠟⠁        ▐██▌        ⠈⠻⣦⡀⠈⢻⣦ ⠐⢕⠄
 ⢀⢕⠁ ⣼⠏ ⣠⡿⠁         ▝▘▐▌▝▘         ⠈⢿⣄ ⠹⣧  ⢕
 ⢔⠁ ⢜⠏ ⣰⡟         ▗▄▄▟██▙▄▄▖         ⢻⣆ ⠙⢇ ⠐⢕
⢐⠕ ⢐⠕ ⢀⠕        ▗████████████▖        ⢕⠄ ⢑⠄ ⢑⠅
⠔⠅ ⢔⠅ ⢔⠅       ▗██████████████▖       ⢐⢅ ⠐⢕ ⠐⠕
⠁  ⠄  ⠁        ▐██████████████▌        ⠅  ⠁  ⠄
⠁  ⠄  ⠁       ▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀▀       ⠄  ⠁  ⠄
"""

# The color of each character in BELL, by its letter in COLORS.
PAINT = """\
                  vvvvvvvvvv
            vvvvvvvvvvvvvvvvvvvvv
         vvvvv bbbbbbbbbbbbbbbb vvvvv
       vvvvbbbbbb pppppppppp bbbbbb vvv
     vvv bbbb pppppppppppppppppp bbbb vvv
   vvv bbbbppppp    ssssss    pppppbbbb vv
  vvv bbbpppp        ssss        ppppbbb vvv
 vvv bb ppp         ssssss         ppp bb  v
 vv bb pp         rrrrrrrccc         pp bb vv
vv bb pp        rrwwrrrrrrcccc        pp bb vv
vv bb pp       rrwrrrrrrrrccccc       pp bb vv
v  b  p        rrrrrrrrrrrccccc        p  b  v
v  b  p       ssssssssssssssssss       p  b  v
"""

WIDTH = max(map(len, BELL.splitlines()))

COLORS = {
    "p": "#9c86f2",
    "b": "#f08cb8",
    "v": "#ffb07c",
    "s": "#6a4be0",
    "r": "#ff9e6b",
    "c": "#ff5f48",
    "w": "#ffe9d6",
}


def _bell() -> Text:
    rows = zip(BELL.splitlines(), PAINT.splitlines(), strict=True)
    art = Text(no_wrap=True)
    for shapes, paints in rows:
        for shape, paint in zip(shapes, paints, strict=True):
            art.append(shape, COLORS.get(paint))
        art.append(" " * (WIDTH - len(shapes)) + "\n")
    return art


def show(
    address: str, dagster: str | None = None, *, console: Console | None = None
) -> None:
    """Print the splash screen, unless the output goes to a file or another program."""
    console = console or Console(stderr=True)
    if not console.is_terminal:
        return
    links = Table.grid(padding=(0, 2))
    links.add_column(style="dim")
    links.add_column()
    links.add_row("Server", address)
    if dagster:
        links.add_row("Dagster", dagster)
    links.add_row("Docs", DOCS)
    name = Text.assemble(
        ("Cron", "bold #3f9fe0"),
        ("cierge", "bold"),
        (f" {version('croncierge')}", "dim"),
    )
    lines = [name, Text("Wake-up calls for agents.", style="dim"), Text(" "), links]
    # An older Windows terminal may have no characters for the bell.
    if console.encoding.startswith("utf") and console.width >= WIDTH:
        lines.insert(0, _bell())
    width = min(console.width, 80)
    console.print(Text(), Group(*(Align.center(x, width=width) for x in lines)), Text())
