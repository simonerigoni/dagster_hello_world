# Definitions
#
# python -m dagster_hello_world.definitions
#
# `dg dev`, `dg check defs` and `dg list defs` load `defs` from this module,
# see [tool.dg] in pyproject.toml.

from pathlib import Path

import dagster as dg


@dg.definitions
def defs() -> dg.Definitions:
    """Everything in the defs/ folder: assets, checks, job, sensors, resources and executor.

    load_from_defs_folder imports every module of defs/ and collects what it finds there, so a
    new asset only needs a new function in that folder.
    """
    return dg.load_from_defs_folder(path_within_project=Path(__file__).parent)


if __name__ == "__main__":
    loaded = defs()
    asset_graph = loaded.resolve_asset_graph()
    print(f"assets = {sorted(key.to_user_string() for key in asset_graph.get_all_asset_keys())}")
    print(f"checks = {sorted(key.name for key in asset_graph.asset_check_keys)}")
    print(f"jobs = {sorted(job.name for job in loaded.jobs or [])}")
    print(f"schedules = {sorted(schedule.name for schedule in loaded.schedules or [])}")
    print(f"sensors = {sorted(sensor.name for sensor in loaded.sensors or [])}")
