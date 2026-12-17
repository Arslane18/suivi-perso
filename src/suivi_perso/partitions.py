"""Définitions de partitions quotidiennes (une journée civile Europe/Paris par partition)."""

import dagster as dg

from suivi_perso import config

daily_partitions = dg.DailyPartitionsDefinition(
    start_date=config.START_DATE,
    timezone=config.TIMEZONE,
)

garmin_partitions = dg.DailyPartitionsDefinition(
    start_date=config.GARMIN_START_DATE,
    timezone=config.TIMEZONE,
)
