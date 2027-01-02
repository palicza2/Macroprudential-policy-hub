from __future__ import annotations

import base64
import hashlib
import html
from pathlib import Path
from typing import Any, Dict, Optional

import pandas as pd

from glossary import link_headers


def ensure_report_dirs(reports_dir: Path) -> Dict[str, Path]:
    partials_dir = reports_dir / "partials"
    plots_dir = reports_dir / "plots"
    downloads_dir = reports_dir / "downloads"
    partials_dir.mkdir(parents=True, exist_ok=True)
    plots_dir.mkdir(parents=True, exist_ok=True)
    downloads_dir.mkdir(parents=True, exist_ok=True)
    return {"partials": partials_dir, "plots": plots_dir, "downloads": downloads_dir}


def rel_path(base_dir: Path, path: Path) -> str:
    try:
        return path.relative_to(base_dir).as_posix()
    except Exception:
        return path.as_posix()


def wrap_partial(body_html: str) -> str:
    return f"""<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <link rel="stylesheet" href="../../assets/embed.css">
</head>
<body>
    <div class="embed-wrapper">
        {body_html or "<p class='no-data'>No Data</p>"}
    </div>
</body>
</html>"""


def write_partial(base_dir: Path, partials_dir: Path, name: str, html: str) -> str:
    path = partials_dir / f"{name}.html"
    path.write_text(wrap_partial(link_headers(html, "../../#glossary")), encoding="utf-8")
    return rel_path(base_dir, path)


def plotly_script_tag() -> str:
    """Load the plotly.js version bundled with the installed Python package, so page and exported charts match."""
    from plotly.offline import get_plotlyjs, get_plotlyjs_version
    digest = base64.b64encode(hashlib.sha384(get_plotlyjs().encode("utf-8")).digest()).decode("ascii")
    return (
        f'<script charset="utf-8" src="https://cdn.plot.ly/plotly-{get_plotlyjs_version()}.min.js" '
        f'integrity="sha384-{digest}" crossorigin="anonymous"></script>'
    )


def draw_when_visible(plot: str) -> str:
    """Hold a chart back until it has a size.

    In a hidden tab Plotly measures every text as 0 wide and remembers it, so legends and axis labels overlap
    even after a redraw. Scripts in a <template> run only when its content is put on the page.
    """
    return (
        '<div style="height:100%; width:100%;"><template>' + plot + "</template><script>"
        "(function(box) {"
        " new ResizeObserver(function(entries, observer) {"
        " if (!box.offsetWidth || !box.offsetHeight) return;"
        " observer.disconnect();"
        ' box.replaceChildren(document.importNode(box.querySelector("template").content, true));'
        " }).observe(box);"
        " })(document.currentScript.parentElement);"
        "</script></div>"
    )


# The chart fills the frame exactly. The title is page text because Plotly titles do not wrap on narrow screens.
PLOT_PAGE = """<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>{title}</title>
    <style>
        html, body {{ height: 100%; margin: 0; }}
        body {{ display: flex; flex-direction: column; font-family: "Open Sans", verdana, arial, sans-serif; color: #2a3f5f; }}
        h1 {{ margin: 0; padding: 14px 16px 4px; font-size: 17px; font-weight: 400; }}
        #chart {{ flex: 1; min-height: 0; }}
        #chart > div {{ height: 100%; }}
    </style>
    {plotly_script}
</head>
<body>
    <h1>{title}</h1>
    <div id="chart">{plot}</div>
    <script>
        // The frame can change size after the chart is drawn
        new ResizeObserver(function() {{
            var plot = document.getElementById("plot");
            if (plot && plot.offsetWidth && plot.offsetHeight) Plotly.Plots.resize(plot);
        }}).observe(document.getElementById("chart"));
    </script>
</body>
</html>"""


def write_plot_html(base_dir: Path, plots_dir: Path, name: str, fig: Any) -> str:
    if fig is None:
        return ""
    title = fig.layout.title.text or ""
    fig = type(fig)(fig)  # the caller keeps its title
    margin = {"l": 50, "r": 20, "t": 20, "b": 50, **fig.layout.margin.to_plotly_json()}
    fig.update_layout(title=None, margin=margin)
    plot = fig.to_html(full_html=False, include_plotlyjs=False, div_id="plot")
    path = plots_dir / f"{name}.html"
    path.write_text(
        PLOT_PAGE.format(title=html.escape(title), plotly_script=plotly_script_tag(), plot=draw_when_visible(plot)),
        encoding="utf-8",
    )
    return rel_path(base_dir, path)


def write_download(base_dir: Path, downloads_dir: Path, name: str, df: Optional[pd.DataFrame]) -> str:
    if df is None or df.empty:
        return ""
    path = downloads_dir / f"{name}.xlsx"
    df.to_excel(path, index=False)
    return rel_path(base_dir, path)

