"""Run EWKit's RadiativeDecays analysis on one of its Run 3 signal samples.

Needs a clone of EWKit (the config and the sample lists come from there), a ServiceX
deployment with the "ewkit" code generator, and a science image with EWKit compiled in.
"""

from pathlib import Path

from servicex import Resources, Sample, ServiceXSpec, dataset, deliver, query

EWKIT = Path("EWKit")  # your clone of EWKit
# Name a fixed tag. Results are cached by request, so if an image is rebuilt under the same
# name, or the deployment's default image changes, you would get the old results back.
IMAGE = "sslhep/ewkit:<tag>-1"

ANALYSIS = EWKIT / "data" / "RadiativeDecays"


def read_samples(sample_list: Path) -> list[str]:
    """The Rucio DIDs in one of EWKit's sample lists, which leave out the scope"""
    lines = [line.strip() for line in sample_list.read_text().splitlines()]
    names = [line for line in lines if line and not line.startswith("#")]
    return [f"{name.split('.')[0]}:{name}" for name in names]


def make_spec() -> ServiceXSpec:
    # Use the whole list, or another one, for more samples
    samples = read_samples(ANALYSIS / "DAODs" / "Run3_signal.txt")[:1]
    return ServiceXSpec(
        Sample=[
            Sample(
                Name=did.split(":")[1],
                Dataset=dataset.Rucio(did),
                NFiles=1,  # remove to run on every file
                Query=query.EWKit(
                    analysis="RadiativeDecays",
                    config=ANALYSIS / "config.yaml",
                    max_events=1000,  # for each file. Remove to run on every event
                    systematics=False,
                    image=IMAGE,
                ),
                # For each job. If a job runs out of memory, ask for more
                Resources=Resources(memory="6GB"),
            )
            for did in samples
        ]
    )


if __name__ == "__main__":
    print(f"Files: {deliver(make_spec())}")
