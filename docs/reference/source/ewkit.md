# EWKit

EWKit queries make ntuples for electroweak SUSY analyses from ATLAS DAODs, with the CP Algorithms. Each input file gives one ROOT file with the ntuple and the cutflow and metadata histograms.

They need a ServiceX deployment with the `ewkit` code generator, a science image with EWKit compiled in, and a copy of the analysis's config from EWKit.

::::{tab-set}

:::{tab-item} Python

```python
from servicex import query

query.EWKit(
    analysis="RadiativeDecays",
    config="EWKit/data/RadiativeDecays/config.yaml",
    max_events=1000,
    systematics=False,
    image="sslhep/ewkit:<tag>",
)
```
:::

:::{tab-item} YAML File

```yaml
Query: !EWKit
  analysis: RadiativeDecays
  config: EWKit/data/RadiativeDecays/config.yaml
  max_events: 1000
  systematics: false
  image: sslhep/ewkit:<tag>
```
:::

::::

The text of the config is sent with the request. If the config has an `Extend` line, the config that it names is found relative to the first one, and is sent too.

Output is always a ROOT file, so keep the default `OutputFormat`, `root-ttree`.

:::{warning}
Name an image with a fixed tag. Results are cached by request, so if an image is rebuilt under the same name, or the deployment's default image changes, ServiceX returns the earlier results. `IgnoreLocalCache` avoids that.
:::

## API Reference

```{eval-rst}
.. autoclass:: servicex.ewkit.ewkit.EWKitQuery
   :members:
   :no-index:
```
