# Generative Apps

Publish new sandboxed versions of a workspace's generative apps.
These APIs are experimental and may change between releases.

Import from `nominal.experimental.generative_apps`. Look up an app with
{py:func}`~nominal.experimental.generative_apps.get_generative_app`, which takes an authenticated
{py:class}`~nominal.core.NominalClient`, then publish a page to it:

```python
from nominal.experimental.generative_apps import get_generative_app

app = get_generative_app(client, app_rid)
version = app.publish_html("<!doctype html><title>Report</title><p>Hello</p>")
```

## API Reference

```{eval-rst}
.. include:: ../_summaries/nominal.experimental.generative_apps.rst
```
