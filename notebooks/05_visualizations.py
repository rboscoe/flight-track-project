# Databricks notebook source
# MAGIC %md
# MAGIC # January 2024 | Flight performance
# MAGIC Run Gold first. The charts use reporting carrier codes and airport codes from BTS.
# MAGIC The last cell exports the five figures as a ZIP to the project volume.

# COMMAND ----------

from io import BytesIO
from zipfile import ZipFile

import matplotlib.pyplot as plt
from matplotlib.ticker import StrMethodFormatter

catalog = "workspace"
schema = f"{catalog}.flight_pipeline"

# Only collect the small Gold summaries on the notebook driver.
carriers = spark.table(f"{schema}.gold_airline_performance").collect()
airports = (spark.table(f"{schema}.gold_airport_delays")
            .where("departure_delay_rank IS NOT NULL")
            .orderBy("departure_delay_rank", "origin").limit(10).collect())
daily = spark.table(f"{schema}.gold_daily_flight_trends").orderBy("flight_date").collect()

on_time = sorted(carriers, key=lambda r: (-r.on_time_pct, r.airline))
cancel = sorted(carriers, key=lambda r: (-r.cancellation_pct, r.airline))
days = [r.flight_date.day for r in daily]
volume = [r.scheduled_flights for r in daily]
departures = [r.avg_departure_delay_minutes for r in daily]
arrivals = [r.avg_arrival_delay_minutes for r in daily]

# Compare the plotted inputs with the January SQL reports before drawing.
assert len({r.airline for r in carriers}) == 15 == len(carriers)
assert len(airports) == 10 and airports[0].origin == "DSM"
assert round(airports[0].avg_departure_delay_minutes, 2) == 32.01
assert on_time[0].airline == "YX" and round(on_time[0].on_time_pct, 2) == 82.97
assert cancel[0].airline == "AS" and round(float(cancel[0].cancellation_pct), 2) == 17.55
assert days == list(range(1, 32)) and sum(volume) == 547271
assert max(volume) == volume[1] == 18977
assert round(max(arrivals), 2) == round(arrivals[14], 2) == 50.48
assert round(max(departures), 2) == round(departures[14], 2) == 49.15
print("PASS: 15 airlines, 10 ranked origins and 31 dates match January checks.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Chart helpers
# MAGIC The same figure is displayed inline and saved in memory for export.

# COMMAND ----------

ink = "#152f49"
teal = "#007d78"
orange = "#c34e1c"
blue = "#346991"
muted = "#506379"
grid = "#dce5ec"
images = {}


def chart(number, title, subtitle, height=5.2):
    fig, ax = plt.subplots(figsize=(10, height), facecolor="white")
    fig.subplots_adjust(left=0.10, right=0.95, top=1-1.12/height, bottom=0.75/height)
    fig.text(.055, 1-.29/height, f"{number:02d}   /   US FLIGHTS     +     JANUARY 2024",
             fontsize=9, weight="bold", color=teal)
    fig.text(.055, 1-.65/height, title, fontsize=19, weight="bold", color=ink)
    fig.text(.055, 1-.91/height, subtitle, fontsize=10, color=muted)
    fig.text(.055, .17/height, "Source   /   US Bureau of Transportation Statistics    •    Reporting Carrier On-Time Performance",
             fontsize=8, color=muted)
    ax.set_axisbelow(True)
    ax.tick_params(length=0, pad=7, colors=ink, labelsize=10)
    for spine in ax.spines.values():
        spine.set_visible(False)
    return fig, ax


def finish(fig, filename):
    buffer = BytesIO()
    fig.savefig(buffer, format="png", dpi=160)
    images[filename] = buffer.getvalue()
    plt.show()
    plt.close(fig)


def bars(number, title, subtitle, labels, values, unit, limit, color, filename):
    fig, ax = chart(number, title, subtitle, 2 + .29 * len(labels))
    bars = ax.barh(labels, values, height=.64, color=blue)
    bars[0].set_color(color)
    ax.invert_yaxis()
    ax.set_xlim(0, limit)
    ax.grid(axis="x", color=grid)
    ax.bar_label(bars, labels=[f"{v:.2f}{unit}" for v in values], padding=5,
                 fontsize=9, color=ink)
    finish(fig, filename)


def timeline(ax):
    ax.set_xlim(.5, 31.5)
    ax.set_xticks(range(1, 32, 3))
    ax.grid(axis="y", color=grid)
    ax.yaxis.set_major_formatter(StrMethodFormatter("{x:,.0f}"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## On-time arrivals
# MAGIC An arrival less than 15 minutes late counts as on time. Cancellations and diversions are excluded.

# COMMAND ----------

bars(1, "On-time arrivals by reporting carrier", "Share of eligible arrivals   /   525,370 flights",
     [r.airline for r in on_time], [r.on_time_pct for r in on_time],
     "%", 100, teal, "01_on_time.png")

# COMMAND ----------

bars(2, "Origins with the longest departure delays", "Average minutes   /   Top 10 of 86 origins with at least 1,000 observed departures",
     [r.origin for r in airports], [r.avg_departure_delay_minutes for r in airports],
     "", 37, orange, "02_airports.png")

# COMMAND ----------

bars(3, "Cancellation rates by reporting carrier", "Share of all scheduled flights   /   20,389 cancellations across 547,271 flights",
     [r.airline for r in cancel], [float(r.cancellation_pct) for r in cancel],
     "%", 20, orange, "03_cancellations.png")

# COMMAND ----------

fig, ax = chart(4, "Daily scheduled flights", "Flights by day of January   /   Includes cancellations and diversions")
timeline(ax)
ax.set_ylim(14000, 20000)
ax.plot(days, volume, color=teal, lw=2.4, marker="o", ms=4)
ax.fill_between(days, 14000, volume, color=teal, alpha=.07)
ax.annotate(f"Jan 2   /   {volume[1]:,}", (2, volume[1]), xytext=(6, 12),
            textcoords="offset points", color=ink, weight="bold")
finish(fig, "04_volume.png")

# COMMAND ----------

fig, ax = chart(5, "Departure and arrival delays", "Mean minutes by day of January   /   Negative values indicate early flights")
timeline(ax)
ax.set_ylim(-12, 63)
ax.axhline(0, lw=1, color=muted)
ax.plot(days, departures, color=blue, lw=2.2, marker="o", ms=4, label="Departure")
ax.plot(days, arrivals, color=orange, lw=2.2, ls="--", marker="s", ms=4, label="Arrival")
ax.legend(loc="upper right", frameon=False)
ax.annotate(f"Jan 15   /   {arrivals[14]:.2f} min arrival delay", (15, arrivals[14]),
            xytext=(0, 12), textcoords="offset points", ha="center", color=ink, weight="bold")
finish(fig, "05_delays.png")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Export the figures
# MAGIC Download the archive from Catalog. Building it in memory lets the volume receive one sequential write.

# COMMAND ----------

assert len(images) == 5
archive = BytesIO()
with ZipFile(archive, "w") as bundle:
    for name, data in images.items():
        bundle.writestr(name, data)
path = f"/Volumes/{catalog}/flight_pipeline/raw_flights/january_2024_charts.zip"
with open(path, "wb") as output:
    output.write(archive.getvalue())
with open(path, "rb") as source:
    assert source.read() == archive.getvalue()
print("PASS: five PNG charts exported and verified", path)
