# Weather dashboard
#
# python -m dagster_hello_world.dashboard

import base64
import io
from collections.abc import Sequence
from datetime import date
from html import escape

from matplotlib.figure import Figure

# The columns of city_summary, in the order the page shows them
SUMMARY_HEADER = [
    "City",
    "Country",
    "Population",
    "Elevation (m)",
    "Days",
    "Min (°C)",
    "Max (°C)",
    "Average (°C)",
    "Rain (mm)",
]

# Plain CSS in the page itself, so the report is one file that works offline
STYLE = """
body { font-family: sans-serif; margin: 2rem auto; max-width: 62rem; color: #222; }
table { border-collapse: collapse; width: 100%; }
th, td { border-bottom: 1px solid #ddd; padding: 0.4rem 0.6rem; text-align: right; }
th:nth-child(-n+2), td:nth-child(-n+2) { text-align: left; }
th { background: #f3f3f3; }
.charts { display: grid; grid-template-columns: repeat(auto-fit, minmax(22rem, 1fr)); gap: 1rem; }
.charts img { width: 100%; }
footer { color: #777; margin-top: 2rem; font-size: 0.85rem; }
"""


def png_data_uri(figure: Figure) -> str:
    """The figure as a PNG that can be embedded in HTML or markdown, without a file."""
    image = io.BytesIO()
    figure.savefig(image, format="png")
    return "data:image/png;base64," + base64.b64encode(image.getvalue()).decode("ascii")


def city_chart(city: str, days: Sequence[tuple]) -> str:
    """Draw the average temperature of a city per day, between its lowest and highest.

    days has the day, the maximum, the minimum and the average of every day, all filled in.
    """
    day, highest, lowest, average = zip(*days, strict=True)
    # Figure is used instead of pyplot, so no window or global state is involved
    figure = Figure(figsize=(6, 3))
    axes = figure.subplots()
    axes.fill_between(day, lowest, highest, color="#a9d5f5", label="Minimum to maximum")
    axes.plot(day, average, color="#4c78a8", label="Average")
    axes.set_ylabel("Temperature (°C)")
    axes.set_title(city)
    axes.legend(loc="best", fontsize="small")
    figure.autofmt_xdate()
    figure.tight_layout()
    return png_data_uri(figure)


def _cell(value: object) -> str:
    """One table cell. A missing value, for example a city without facts, is a dash."""
    if value is None:
        text = "–"
    elif isinstance(value, int):
        text = f"{value:,}"
    else:
        text = str(value)
    return f"<td>{escape(text)}</td>"


def render_dashboard(summary: Sequence[tuple], daily: Sequence[tuple], generated_at: str) -> str:
    """The whole page: the summary table, then the temperature chart of each city.

    summary has the columns of city_summary, daily has city, day, maximum, minimum, average.
    """
    header = "".join(f"<th>{escape(name)}</th>" for name in SUMMARY_HEADER)
    body = "".join(f"<tr>{''.join(_cell(value) for value in row)}</tr>" for row in summary)

    charts = []
    for city, *_ in summary:
        # A day without temperatures cannot be drawn. The no_null_temperatures check reports it
        days = [row[1:] for row in daily if row[0] == city and None not in row[1:]]
        if days:
            charts.append(
                f'<img alt="Temperatures of {escape(city)}" src="{city_chart(city, days)}">'
            )
        else:
            charts.append(f"<p>{escape(city)}: No temperatures yet.</p>")

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>Weather dashboard</title>
<style>{STYLE}</style>
</head>
<body>
<h1>Weather dashboard</h1>
<h2>Cities</h2>
<table>
<tr>{header}</tr>
{body}
</table>
<h2>Temperatures per day</h2>
<div class="charts">
{"".join(charts)}
</div>
<footer>Generated on {escape(generated_at)} by the weather_dashboard asset.</footer>
</body>
</html>
"""


if __name__ == "__main__":
    # A page made of two invented cities, to try the layout without Dagster or a database
    sample_summary = [
        ("Alpha", "Italy", 100_000, 50, 2, 10.0, 20.0, 15.0, 2.0),
        ("Beta", "Norway", 200_000, 15, 2, 15.0, 30.0, 22.5, 2.0),
    ]
    sample_daily = [
        (city, date(2026, 11, day), 20.0 + shift, 10.0 + shift, 15.0 + shift)
        for city, shift in [("Alpha", 0.0), ("Beta", 5.0)]
        for day in (2, 3)
    ]
    page = render_dashboard(sample_summary, sample_daily, generated_at="today")
    print(f"Sample dashboard: {len(sample_summary)} cities, {len(page)} characters of HTML")
